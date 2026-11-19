"""Provider routing and embedding isolation with only mocked clients/storage."""

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from langchain_core.runnables import RunnableLambda
from pydantic import ValidationError

from backend.analysis import service
from backend.analysis.models import AnalysisRequest, AnalysisResult
from backend.api.dependencies import get_db
from backend.api.routes import m2
from backend.cases import service as cases_service
from backend.cases.service import EmbeddingService
from backend.config.key_store import AIConfig, load_openai_key
from backend.features.runtime import M2Runtime

T = datetime(2026, 1, 1, tzinfo=timezone.utc)
FAKE_KEY = "test-only-not-a-real-key"


def config(provider="deepseek", **changes):
    values = dict(provider=provider, api_key=FAKE_KEY, model="deepseek-v4-pro")
    return AIConfig(**(values | changes))


def result():
    return AnalysisResult(
        summary="Mock analysis",
        stages=[
            dict(
                stage="unknown",
                start_time=T,
                end_time=T + timedelta(minutes=1),
                confidence=0.5,
                evidence="Mock observations only",
            )
        ],
        turning_points=[],
    )


def test_deepseek_defaults_and_existing_normalization():
    value = config()
    assert value.base_url == "https://api.deepseek.com/v1"
    custom = config(base_url="  https://proxy.example/v1/  ")
    assert custom.base_url == "https://proxy.example/v1"
    assert config(model=" deepseek-flash ").model == "deepseek-flash"
    settings = SimpleNamespace(ai_config=lambda: value)
    load_openai_key(settings)
    assert settings.openai_api_key.get_secret_value() == ""


@pytest.mark.parametrize(
    "changes",
    [
        {"api_key": "short"},
        {"api_key": "fake key with spaces"},
        {"base_url": "https://user:pass@proxy.example/v1"},
        {"base_url": "https://proxy.example/v1?key=fake"},
        {"model": " "},
    ],
)
def test_deepseek_keeps_existing_validation(changes):
    with pytest.raises(ValidationError):
        config(**changes)


@pytest.mark.parametrize("model_name", ["deepseek-v4-pro", "deepseek-flash"])
async def test_deepseek_model_uses_disabled_thinking_and_function_calling(
    monkeypatch, model_name
):
    output = result()
    prompts = []

    async def invoke(prompt):
        prompts.append(prompt)
        return output

    model = Mock()
    model.with_structured_output.return_value = RunnableLambda(invoke)
    constructor = Mock(return_value=model)
    monkeypatch.setattr(service, "ChatOpenAI", constructor)
    original_client = httpx.AsyncClient

    def forbidden_http(request):
        raise AssertionError("No provider HTTP request is permitted in this test")

    def client(**kwargs):
        return original_client(transport=httpx.MockTransport(forbidden_http), **kwargs)

    monkeypatch.setattr(service.httpx, "AsyncClient", client)
    inputs = dict(
        symbol="BTC-USDT-SWAP",
        start=T.isoformat(),
        end=(T + timedelta(minutes=1)).isoformat(),
        observations="[]",
    )
    actual = await service.deepseek_analysis(config(model=model_name), inputs, 17)
    assert actual == output
    kwargs = constructor.call_args.kwargs
    assert kwargs["model"] == model_name
    assert kwargs["temperature"] == 0 and kwargs["max_retries"] == 2
    assert kwargs["extra_body"] == {"thinking": {"type": "disabled"}}
    assert kwargs["api_key"] == FAKE_KEY
    assert kwargs["base_url"] == "https://api.deepseek.com/v1"
    assert kwargs["timeout"] == kwargs["http_async_client"].timeout.read == 17
    assert kwargs["http_async_client"].is_closed
    model.with_structured_output.assert_called_once_with(
        AnalysisResult, method="function_calling"
    )
    assert prompts[0].to_messages() == service.PROMPT.format_messages(**inputs)


@pytest.mark.parametrize("provider", ["deepseek", "openai", "claude"])
async def test_analysis_dispatch_is_explicit_and_completes_valid_output(
    monkeypatch, provider
):
    active = config(provider)
    settings = SimpleNamespace(
        ai_config=lambda: active, analysis_concurrency=1, ai_timeout_seconds=10
    )
    rows = [dict(time=T, symbol="BTC-USDT-SWAP", quality=1)]
    pool = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetch=AsyncMock(return_value=rows),
        execute=AsyncMock(),
    )
    handlers = {}
    for name in ("deepseek", "openai", "claude"):
        handlers[name] = AsyncMock(return_value=result())
        monkeypatch.setattr(service, name + "_analysis", handlers[name])
    owner = service.FeatureExtractionService(pool, settings)
    assert owner.configured()
    request = AnalysisRequest(
        symbol="BTC-USDT-SWAP", start_time=T, end_time=T + timedelta(minutes=1)
    )
    await owner._run(uuid4(), request)
    for name, handler in handlers.items():
        assert handler.await_count == int(name == provider)
    assert handlers[provider].call_args.args[0] is active
    sql, _, payload, _ = pool.execute.call_args.args
    assert "status='completed'" in sql
    assert json.loads(payload)["summary"] == "Mock analysis"


async def test_deepseek_disables_embeddings_and_skips_opportunity_work(monkeypatch):
    settings = SimpleNamespace(ai_config=lambda: config())
    embeddings = EmbeddingService(settings)
    client = Mock(side_effect=AssertionError("Provider calls are forbidden"))
    monkeypatch.setattr(cases_service, "AsyncOpenAI", client)
    assert not embeddings.configured()
    with pytest.raises(RuntimeError, match="Embeddings service is not configured"):
        await embeddings.embed({})
    runtime = M2Runtime.__new__(M2Runtime)
    runtime.embeddings = embeddings
    runtime.opportunities = SimpleNamespace(scan_symbol=AsyncMock())
    runtime.instruments = AsyncMock()

    async def job(name, callback):
        assert name == "opportunities"
        await callback()

    runtime._job = AsyncMock(side_effect=job)
    await runtime.opportunity_tick()
    runtime.instruments.assert_not_awaited()
    runtime.opportunities.scan_symbol.assert_not_awaited()
    client.assert_not_called()


async def test_deepseek_case_routes_report_embeddings_unavailable(monkeypatch):
    provider_client = Mock(side_effect=AssertionError("Provider calls are forbidden"))
    monkeypatch.setattr(cases_service, "AsyncOpenAI", provider_client)
    database = SimpleNamespace(fetch=AsyncMock())
    runtime = SimpleNamespace(
        embeddings=EmbeddingService(SimpleNamespace(ai_config=lambda: config())),
        cases=SimpleNamespace(save=AsyncMock(), search=AsyncMock()),
    )
    app = FastAPI()
    app.include_router(m2.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: database
    app.dependency_overrides[m2.get_runtime] = lambda: runtime
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/cases", json={"task_id": str(uuid4()), "title": "Mock case"}
        )
        assert response.status_code == 503
        assert response.json()["detail"] == "Embeddings service is not configured"
        response = await client.get(
            "/api/cases/search",
            params=dict(
                symbol="BTC-USDT-SWAP",
                start_time=T.isoformat(),
                end_time=(T + timedelta(minutes=1)).isoformat(),
            ),
        )
        assert response.status_code == 503
        assert response.json()["detail"] == "Embeddings service is not configured"
    database.fetch.assert_not_awaited()
    runtime.cases.save.assert_not_awaited()
    runtime.cases.search.assert_not_awaited()
    provider_client.assert_not_called()

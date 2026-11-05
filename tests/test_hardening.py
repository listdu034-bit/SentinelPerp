"""Regression coverage for synchronous budgets and production exposure."""

import asyncio
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from backend.api.main import create_app
from backend.cases.service import CaseService, EmbeddingService
from backend.config.settings import Settings
from tests.test_m2 import NOW, SYMBOL, feature, feature_snapshot, request
from tests.test_m2 import api as m2_api

api = m2_api


def test_docs_disabled_by_default():
    app = create_app(Settings(_env_file=None))
    client = TestClient(app)
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404


@pytest.mark.parametrize("budget", [0, 0.9, 61])
def test_sync_budget_bounds(budget):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, ai_sync_timeout_seconds=budget)


def test_analysis_list_order_limit_and_bad_rows(api, caplog):
    client, db, _ = api
    newer, older = uuid4(), uuid4()
    task = dict(
        request().model_dump(),
        status="pending",
        created_at=NOW,
        updated_at=NOW,
        result=None,
        error=None,
    )
    db.fetch.return_value = [
        dict(task, id=newer),
        dict(task, id=uuid4(), result="secret invalid json"),
        dict(task, id=older),
    ]
    response = client.get("/api/analysis?limit=2")
    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [str(newer), str(older)]
    sql, limit = db.fetch.call_args.args
    assert "ORDER BY created_at DESC" in sql and limit == 2
    assert "Skipping invalid" in caplog.text
    assert "secret" not in caplog.text
    for limit in (1, 100, 500):
        assert client.get(f"/api/analysis?limit={limit}").status_code == 200
    for limit in (0, 501):
        assert client.get(f"/api/analysis?limit={limit}").status_code == 422


def test_opportunity_detail_freshness_and_decode(api):
    client, db, _ = api
    row = dict(
        symbol=SYMBOL,
        observed_at=NOW,
        expires_at=NOW,
        stage="accumulation",
        similarity=0.9,
        confidence=0.8,
        historical_success_rate=None,
        labeled_cases=0,
        matches="[]",
    )
    db.fetchrow.return_value = row
    db.fetch.return_value = [row]
    detail = client.get(f"/api/opportunities/{SYMBOL}")
    assert detail.status_code == 200
    assert detail.json() == client.get("/api/opportunities").json()[0]
    sql, symbol = db.fetchrow.call_args.args
    assert "expires_at > now()" in sql and symbol == SYMBOL
    # The database predicate excludes both expired and absent records.
    for _state in ("expired", "absent"):
        db.fetchrow.return_value = None
        assert client.get(f"/api/opportunities/{SYMBOL}").status_code == 404
    assert client.get("/api/opportunities/invalid").status_code == 422


async def test_embedding_deadline_cancels_before_case_write(monkeypatch):
    import backend.cases.service as module

    real_timeout = asyncio.timeout
    monkeypatch.setattr(module.asyncio, "timeout", lambda _: real_timeout(0.01))

    async def slow(**kwargs):
        await asyncio.sleep(10)

    client = SimpleNamespace(embeddings=SimpleNamespace(create=slow))
    embeddings = EmbeddingService(Settings(_env_file=None), client)
    store = SimpleNamespace(
        fetchrow=AsyncMock(
            return_value=dict(
                symbol=SYMBOL,
                result=dict(
                    feature_snapshot=feature_snapshot([feature().model_dump()])
                ),
            )
        ),
        acquire=AsyncMock(),
    )
    service = CaseService(store, embeddings, "test")
    from backend.api.routes.m2 import CaseRequest

    with pytest.raises(TimeoutError):
        await service.save(CaseRequest(task_id=uuid4(), title="Timeout"))
    store.acquire.assert_not_called()


def test_case_api_timeout_errors(api):
    client, _, runtime = api
    runtime.embeddings = SimpleNamespace(
        configured=lambda: True, embed=AsyncMock(side_effect=TimeoutError)
    )
    runtime.cases = SimpleNamespace(save=AsyncMock(side_effect=TimeoutError))
    response = client.post("/api/cases", json=dict(task_id=str(uuid4()), title="A"))
    assert response.status_code == 504 and "timed out" in response.text
    response = client.get("/api/cases/search", params=request().model_dump(mode="json"))
    assert response.status_code == 504 and "timed out" in response.text


@pytest.mark.parametrize("provider", ["openai", "claude"])
async def test_settings_slow_upstream_within_budget(monkeypatch, provider):
    from backend.api.routes import settings as routes
    from backend.config.key_store import AIConfig

    calls = []

    class Client:
        def __init__(self, *, timeout, **kwargs):
            self.timeout = timeout

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def get(self, *args, **kwargs):
            # Simulate a 25-second read using the configured transport budget.
            assert self.timeout > 25
            calls.append("get")
            return SimpleNamespace(
                raise_for_status=lambda: None,
                json=lambda: {"data": [{"id": "slow-model"}]},
            )

        async def post(self, *args, **kwargs):
            assert self.timeout > 25
            calls.append("post")
            return SimpleNamespace(raise_for_status=lambda: None)

    monkeypatch.setattr(routes.httpx, "AsyncClient", Client)
    config = AIConfig(provider=provider, api_key="test-key-123", model="test")
    req = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(settings=Settings(_env_file=None)))
    )
    assert (await routes.test(config, req))["success"] is True
    if provider == "openai":
        assert (await routes.fetch_models(config, 60))["models"] == ["slow-model"]
        assert calls == ["post", "get"]


async def test_settings_total_deadline_errors(monkeypatch):
    from fastapi import HTTPException

    from backend.api.routes import settings as routes
    from backend.config.key_store import AIConfig

    real_timeout = asyncio.timeout
    monkeypatch.setattr(routes.asyncio, "timeout", lambda _: real_timeout(0.01))

    class Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def get(self, *args, **kwargs):
            await asyncio.sleep(10)

        post = get

    monkeypatch.setattr(routes.httpx, "AsyncClient", Client)
    config = AIConfig(api_key="test-key-123", model="test")
    req = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(settings=Settings(_env_file=None)))
    )
    result = await routes.fetch_models(config, 60)
    assert result["source"] == "fallback" and "超时" in result["warning"]
    with pytest.raises(HTTPException) as error:
        await routes.test(config, req)
    assert error.value.status_code == 502 and "超时" in error.value.detail


@pytest.mark.parametrize("location", ["~ ^/(auth|users)/", "/api/", "/ws/"])
def test_nginx_overwrites_forwarded_client_ip(location):
    root = Path(__file__).resolve().parents[1]
    config = (root / "docker/frontend.nginx.conf").read_text()
    block = config.split(f"location {location} {{", 1)[1].split("}\n", 1)[0]
    assert "proxy_set_header X-Forwarded-For $remote_addr;" in block
    assert "$proxy_add_x_forwarded_for" not in config


def test_api_trusts_forwarded_ips_only_with_loopback_port_binding():
    root = Path(__file__).resolve().parents[1]
    compose = (root / "docker-compose.yml").read_text()
    api_service = compose.split("\n  api:\n", 1)[1].split("\n  frontend:\n", 1)[0]
    assert re.search(r'^      FORWARDED_ALLOW_IPS: "\*"(?:\s+#.*)?$', api_service, re.M)
    ports = api_service.split("    ports:\n", 1)[1].split("    restart:", 1)[0]
    assert ports.strip() == '- "127.0.0.1:8000:8000"'


def compose_service(compose, service):
    return re.search(
        rf"^  {service}:\n(.*?)(?=^  \w|^volumes:|\Z)", compose, re.M | re.S
    ).group(1)


def memory_bytes(value):
    amount, unit = re.fullmatch(r"(\d+)([mg])b?", value.lower()).groups()
    return int(amount) * 1024 ** {"m": 2, "g": 3}[unit]


@pytest.mark.parametrize(
    "service, variable, default",
    [
        ("timescaledb", "DB_MEM_LIMIT", "2500m"),
        ("redis", "REDIS_MEM_LIMIT", "1g"),
        ("backend", "COLLECTOR_MEM_LIMIT", "1500m"),
        ("api", "API_MEM_LIMIT", "768m"),
        ("frontend", "FRONTEND_MEM_LIMIT", "128m"),
    ],
)
def test_compose_service_resource_limits(service, variable, default):
    root = Path(__file__).resolve().parents[1]
    compose = (root / "docker-compose.yml").read_text()
    logging = compose.split("x-logging: &default-logging\n", 1)[1].split(
        "\nservices:", 1
    )[0]
    assert re.search(r"^  driver: json-file$", logging, re.M)
    assert re.search(r"^    max-size: 50m$", logging, re.M)
    assert re.search(r'^    max-file: "3"$', logging, re.M)
    block = compose_service(compose, service)
    assert "    logging: *default-logging\n" in block
    assert f"    mem_limit: ${{{variable}:-{default}}}\n" in block
    if service == "redis":
        maxmemory = re.search(r'"--maxmemory", "(\w+)"', block).group(1)
        assert maxmemory == "768mb"
        assert memory_bytes(maxmemory) < memory_bytes(default)
    elif service == "timescaledb":
        buffers = re.search(r'"shared_buffers=(\w+)"', block).group(1)
        assert buffers == "1GB"
        assert memory_bytes(buffers) < memory_bytes(default)
        assert '"maintenance_work_mem=256MB"' in block
        assert '"effective_cache_size=2GB"' in block
        assert "max_connections" not in block

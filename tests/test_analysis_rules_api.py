"""Auth, route ordering, finality, no-AI and input disclosure contracts."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_analysis_explanations import archived, output, snapshot
from test_m2 import api as api_fixture
from test_rolling_features import SYMBOL, T

from backend.analysis.explain import public_row
from backend.analysis.snapshot import NoData, NotFinal
from backend.api.auth import current_user
from backend.api.routes import analysis_rules

api = api_fixture


@pytest.fixture
def endpoints(api, monkeypatch):
    client, db, _ = api
    row = archived(status="completed", result=output().model_dump())
    service = SimpleNamespace(
        configured=lambda: True,
        request=AsyncMock(return_value=public_row(row, cached=True)),
        get=AsyncMock(
            side_effect=lambda _id, include: public_row(row, include_input=include)
        ),
        recent=AsyncMock(return_value=[public_row(row)]),
    )
    client.app.state.m2 = SimpleNamespace(explanations=service)
    build = AsyncMock(return_value=snapshot())
    monkeypatch.setattr(analysis_rules, "build_snapshot", build)
    return client, service, build, row


def test_auth_required_on_all_new_endpoints(endpoints):
    client, _, _, row = endpoints
    client.app.dependency_overrides.pop(current_user)
    for method, path, kwargs in [
        ("GET", "/api/analysis/rules", {"params": {"symbol": SYMBOL}}),
        ("POST", "/api/analysis/explanations", {"json": {"symbol": SYMBOL}}),
        ("GET", "/api/analysis/explanations", {}),
        ("GET", f"/api/analysis/explanations/{row['id']}", {}),
    ]:
        assert client.request(method, path, **kwargs).status_code == 401


def test_rules_read_works_without_ai_and_does_not_hit_legacy_uuid_route(endpoints):
    client, service, build, _ = endpoints
    service.configured = lambda: False
    response = client.get("/api/analysis/rules", params={"symbol": SYMBOL})
    assert response.status_code == 200, response.text
    assert response.json()["fingerprint"] == "abc"
    build.assert_awaited_once()
    service.request.assert_not_awaited()
    response = client.post("/api/analysis/explanations", json={"symbol": SYMBOL})
    assert response.status_code == 503
    assert response.json()["error"]["code"] == 503
    assert response.json()["error"]["message"] == "AI 服务未配置"
    assert client.get("/api/analysis/explanations").status_code == 503


@pytest.mark.parametrize(
    "error,code", [(NotFinal(), 409), (NoData(), 404), (ValueError(), 422)]
)
def test_snapshot_failures_are_http_errors(endpoints, error, code):
    client, service, build, _ = endpoints
    build.side_effect = error
    service.request.side_effect = error
    response = client.get("/api/analysis/rules", params={"symbol": SYMBOL})
    assert response.status_code == code
    assert response.json()["error"]["code"] == code
    explanation_response = client.post(
        "/api/analysis/explanations", json={"symbol": SYMBOL}
    )
    assert explanation_response.status_code == code
    assert explanation_response.json()["error"]["code"] == code
    if code == 409:
        assert response.json()["error"]["message"] == "该时点尚未最终确定"
        assert explanation_response.json()["error"]["message"] == "该时点尚未最终确定"


def test_include_input_is_opt_in_and_recent_uses_stored_counts(endpoints):
    client, _, _, row = endpoints
    path = f"/api/analysis/explanations/{row['id']}"
    response = client.get(path)
    assert response.status_code == 200, response.text
    assert "input" not in response.json()
    assert (
        client.get(path, params={"include_input": "true"}).json()["input"]
        == row["input"]
    )
    recent = client.get("/api/analysis/explanations").json()[0]
    assert "input" not in recent
    assert recent["triggered_count"] == recent["insufficient_count"] == 0
    assert client.get("/api/analysis/explanations?limit=0").status_code == 422


def test_completed_200_and_pending_202(endpoints):
    client, service, _, row = endpoints
    assert (
        client.post("/api/analysis/explanations", json={"symbol": SYMBOL}).status_code
        == 200
    )
    service.request.return_value = public_row(archived())
    response = client.post(
        "/api/analysis/explanations",
        json={
            "symbol": SYMBOL,
            "time": T.isoformat(),
        },
    )
    assert response.status_code == 202 and response.json()["status"] == "pending"
    assert "input" not in response.json()
    service.get.return_value = None
    service.get.side_effect = None
    assert client.get(f"/api/analysis/explanations/{row['id']}").status_code == 404


def test_bad_input_and_queue_full(endpoints):
    client, service, _, _ = endpoints
    assert client.get("/api/analysis/rules?symbol=bad").status_code == 422
    assert (
        client.post(
            "/api/analysis/explanations",
            json={
                "symbol": SYMBOL,
                "time": "2026-11-01T00:00:00",
            },
        ).status_code
        == 422
    )
    service.request.side_effect = OverflowError()
    assert (
        client.post("/api/analysis/explanations", json={"symbol": SYMBOL}).status_code
        == 429
    )

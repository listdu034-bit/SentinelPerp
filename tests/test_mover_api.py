"""Verification that retired movers and legacy library/consensus routes return 404."""

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.config.settings import Settings


def _clear_inprogress():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


@pytest.fixture
def retired_routes_client():
    _clear_inprogress()
    limiter.reset()
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    try:
        yield TestClient(app)
    finally:
        limiter.reset()
        _clear_inprogress()


def test_removed_movers_and_legacy_library_routes_return_404(retired_routes_client):
    for path in (
        "/api/movers",
        "/api/movers/summary",
        "/api/movers/1",
        "/api/library/bounds",
        "/api/library/preview",
        "/api/library/cases",
        "/api/library/consensus",
    ):
        assert retired_routes_client.get(path).status_code == 404

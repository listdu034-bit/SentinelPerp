"""Authenticated public API, real routing/error envelope, in-memory intent store."""

from datetime import datetime, timezone

from test_m2 import api as api_fixture
from test_reference_symbols import ModesDB

from backend.api.auth import current_user
from backend.api.dependencies import get_db

api = api_fixture


def test_mode_put_get_idempotence_effective_minute_and_auth(api):
    client, _, _ = api
    db = ModesDB()

    async def connection():
        yield db

    client.app.dependency_overrides[get_db] = connection
    before = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    url = "/api/v1/collection/modes/BTC-USDT-SWAP"
    result = client.put(url, json={"mode": "reference", "note": "context"})
    assert result.status_code == 200, result.text
    effective = datetime.fromisoformat(result.json()["effective_minute"])
    assert 180 <= (effective - before).total_seconds() <= 240
    assert client.put(url, json={"mode": "reference"}).json()["changed"] is False
    history = client.get("/api/v1/collection/modes")
    assert history.status_code == 200 and len(history.json()["history"]) == 1
    assert client.put(url, json={"mode": "full"}).status_code == 409
    assert client.put(url, json={"mode": "excluded"}).status_code == 422
    client.app.dependency_overrides.pop(current_user)
    assert client.get("/api/v1/collection/modes").status_code == 401
    assert client.put(url, json={"mode": "reference"}).status_code == 401

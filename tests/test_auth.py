"""Real authentication boundaries without external database/Redis services."""

import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from jose import jwt
from prometheus_client import REGISTRY
from starlette.websockets import WebSocketDisconnect

from backend.api.auth import AuthService
from backend.api.dependencies import get_redis
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.config.settings import Settings


@pytest.fixture
def auth_api():
    limiter.reset()
    app = create_app(
        Settings(
            _env_file=None,
            api_docs_enabled=True,
            api_auth_username="operator",
            api_auth_password="correct password",
            api_jwt_secret="test-signing-key-" * 4,
            m2_scheduler_enabled=False,
        )
    )
    app.state.auth = AuthService(app.state.settings)
    revoked = {}

    async def get(key):
        return revoked.get(key)

    async def set_(key, value, **kwargs):
        revoked[key] = value

    async def delete(key):
        revoked.pop(key, None)

    redis = SimpleNamespace(
        delete=AsyncMock(side_effect=delete),
        get=AsyncMock(side_effect=get),
        set=AsyncMock(side_effect=set_),
    )
    app.dependency_overrides[get_redis] = lambda: redis
    app.state.redis = SimpleNamespace(connection=lambda: redis)
    yield TestClient(app), app, redis
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def login(client):
    result = client.post(
        "/auth/jwt/login", data={"username": "operator", "password": "correct password"}
    )
    assert result.status_code == 200
    assert result.headers["cache-control"] == "no-store"
    return result.json()["access_token"]


@pytest.mark.parametrize(
    "path",
    [
        "/users/me",
        "/api/v1/status",
        "/api/opportunity-model/phases/BTC-USDT-SWAP",
        "/metrics",
    ],
)
def test_no_anonymous_business_access(auth_api, path):
    assert auth_api[0].get(path).status_code == 401


def test_login_me_and_revocation(auth_api):
    client, _, redis = auth_api
    token = login(client)
    headers = {"Authorization": f"Bearer {token}"}
    assert client.get("/users/me", headers=headers).json()["username"] == "operator"
    assert client.post("/auth/jwt/logout", headers=headers).status_code == 204
    assert redis.delete.await_count == 1
    assert client.get("/users/me", headers=headers).status_code == 401
    assert (
        client.get(
            "/users/me", headers={"Authorization": f"Bearer {login(client)}"}
        ).status_code
        == 200
    )


@pytest.mark.parametrize(
    "username,password",
    [("operator", "wrong"), ("wrong", "correct password"), ("", "")],
)
def test_bad_credentials(auth_api, username, password):
    response = auth_api[0].post(
        "/auth/jwt/login", data={"username": username, "password": password}
    )
    assert response.status_code in (401, 422)
    assert "access_token" not in response.text


def test_invalid_expired_and_wrong_algorithm(auth_api):
    client, app, _ = auth_api
    token = login(client)
    claims = jwt.get_unverified_claims(token)
    expired = jwt.encode(
        {**claims, "exp": int(time.time()) - 10}, app.state.auth.key, algorithm="HS256"
    )
    wrong_alg = jwt.encode(claims, app.state.auth.key, algorithm="HS384")
    for invalid in [token + "tampered", "garbage", expired, wrong_alg]:
        assert (
            client.get(
                "/users/me", headers={"Authorization": f"Bearer {invalid}"}
            ).status_code
            == 401
        )


def test_login_rate_limit(auth_api):
    client, _, _ = auth_api
    for _ in range(5):
        assert (
            client.post(
                "/auth/jwt/login", data={"username": "x", "password": "x"}
            ).status_code
            == 401
        )
    assert (
        client.post(
            "/auth/jwt/login", data={"username": "x", "password": "x"}
        ).status_code
        == 429
    )


@pytest.mark.parametrize(
    "message", [{"type": "ping"}, {"type": "authenticate", "token": "bad"}]
)
def test_websocket_requires_valid_first_frame(auth_api, message):
    with auth_api[0].websocket_connect("/ws/market") as ws:
        ws.send_json(message)
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008


def test_websocket_valid_token_reaches_business_handler(auth_api):
    client, _, _ = auth_api
    # Symbol validation runs only after authentication succeeds.
    with client.websocket_connect("/ws/trades/INVALID") as ws:
        ws.send_json({"type": "authenticate", "token": login(client)})
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008


def test_websocket_rejects_foreign_origin(auth_api):
    with pytest.raises(WebSocketDisconnect):
        with auth_api[0].websocket_connect(
            "/ws/market", headers={"origin": "https://foreign.invalid"}
        ):
            pass


def test_credentials_require_a_strong_signing_key():
    with pytest.raises(ValueError, match="API_JWT_SECRET"):
        Settings(
            _env_file=None, api_auth_username="operator", api_auth_password="password"
        )


def test_missing_redis_session_invalidates_signed_token(auth_api):
    client, _, redis = auth_api
    token = login(client)
    redis.get.side_effect = None
    redis.get.return_value = None
    assert (
        client.get(
            "/users/me", headers={"Authorization": f"Bearer {token}"}
        ).status_code
        == 401
    )


def test_logout_closes_existing_websocket(auth_api, monkeypatch):
    import asyncio

    async def producer(ws):
        await ws.send_json({"type": "authenticated"})
        await asyncio.Event().wait()

    monkeypatch.setattr("backend.api.websocket.market", producer)
    client, _, _ = auth_api
    token = login(client)
    with client.websocket_connect("/ws/market") as ws:
        ws.send_json({"type": "authenticate", "token": token})
        assert ws.receive_json()["type"] == "authenticated"
        assert (
            client.post(
                "/auth/jwt/logout", headers={"Authorization": f"Bearer {token}"}
            ).status_code
            == 204
        )
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008


def test_auth_openapi_paths(auth_api):
    response = auth_api[0].get("/openapi.json")
    assert response.status_code == 200
    paths = response.json()["paths"]
    for path, method in (
        ("/auth/jwt/login", "post"),
        ("/users/me", "get"),
        ("/auth/jwt/logout", "post"),
    ):
        assert method in paths[path]
    assert not any(path.startswith("/auth/auth/") for path in paths)


def test_all_registered_business_routes_reject_anonymous(auth_api):
    from fastapi.routing import APIRoute, APIWebSocketRoute

    client, app, _ = auth_api
    public = {"/health", "/health/detailed", "/auth/jwt/login"}
    checked = set()
    for route in app.routes:
        if not isinstance(route, (APIRoute, APIWebSocketRoute)):
            continue
        if route.path in public:
            continue
        path = route.path
        for parameter in route.param_convertors:
            path = path.replace("{" + parameter + "}", "BTC-USDT-SWAP")
        if isinstance(route, APIWebSocketRoute):
            with client.websocket_connect(path) as ws:
                ws.send_json({"type": "authenticate", "token": "invalid"})
                with pytest.raises(WebSocketDisconnect) as exc:
                    ws.receive_json()
                assert exc.value.code == 1008, route.path
            checked.add(("WEBSOCKET", route.path))
            continue
        for method in route.methods:
            response = client.request(method, path)
            assert response.status_code == 401, (method, route.path, response.text)
            checked.add((method, route.path))
    assert checked
    assert ("GET", "/api/v1/status") in checked
    assert ("GET", "/api/opportunity-model/phases/{symbol}") in checked
    assert ("GET", "/metrics") in checked
    assert ("GET", "/users/me") in checked
    assert ("POST", "/auth/jwt/logout") in checked
    assert ("WEBSOCKET", "/ws/market") in checked
    assert ("WEBSOCKET", "/ws/trades/{symbol}") in checked


@pytest.mark.parametrize(
    "password,secret,field",
    [
        ("changeme", "s" * 32, "API_AUTH_PASSWORD"),
        ("your-secure-password-here", "s" * 32, "API_AUTH_PASSWORD"),
        ("your-long-unique-password", "s" * 32, "API_AUTH_PASSWORD"),
        ("replace-me", "s" * 32, "API_AUTH_PASSWORD"),
        ("password", "short", "API_JWT_SECRET"),
        (
            "password",
            "your-independent-random-signing-secret-at-least-32-characters",
            "API_JWT_SECRET",
        ),
    ],
)
def test_auth_rejects_placeholders(password, secret, field):
    with pytest.raises(ValueError, match=field):
        Settings(_env_file=None, api_auth_password=password, api_jwt_secret=secret)


async def test_unconfigured_auth_rejects_even_signed_tokens():
    from fastapi import HTTPException

    service = AuthService(Settings(_env_file=None))
    assert not service.configured
    with pytest.raises(HTTPException) as exc:
        await service.validate(service.issue(), SimpleNamespace(get=AsyncMock()))
    assert exc.value.status_code == 401


def test_unconfigured_login_is_unavailable_before_redis(auth_api):
    client, app, _ = auth_api
    app.state.auth = AuthService(Settings(_env_file=None))
    app.dependency_overrides.clear()
    del app.state.redis
    response = client.post(
        "/auth/jwt/login", data={"username": "admin", "password": "anything"}
    )
    assert response.status_code == 503
    assert client.get("/api/v1/status").status_code == 401


def test_websocket_authentication_timeout(auth_api):
    with auth_api[0].websocket_connect("/ws/market") as ws:
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008


def test_authenticated_metrics_still_available(auth_api):
    client, _, _ = auth_api
    response = client.get(
        "/metrics", headers={"Authorization": f"Bearer {login(client)}"}
    )
    assert response.status_code == 200
    assert "http_requests_total" in response.text


@pytest.mark.parametrize("stage", ["first_frame", "connected"])
@pytest.mark.parametrize("failure", ["connection", "get"])
def test_websocket_redis_failure_is_retryable(auth_api, monkeypatch, stage, failure):
    import asyncio

    from redis.exceptions import ConnectionError as RedisConnectionError

    client, app, redis = auth_api
    token = login(client)
    producer = AsyncMock()

    async def business(ws):
        await producer()
        await ws.send_json({"type": "authenticated"})
        await asyncio.Event().wait()

    monkeypatch.setattr("backend.api.websocket.market", business)

    def fail():
        if failure == "connection":

            def connection():
                raise RedisConnectionError("unavailable")

            app.state.redis.connection = connection
        else:
            redis.get.side_effect = RedisConnectionError("unavailable")

    if stage == "first_frame":
        fail()
    with client.websocket_connect("/ws/market") as ws:
        ws.send_json({"type": "authenticate", "token": token})
        if stage == "connected":
            assert ws.receive_json()["type"] == "authenticated"
            fail()
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1013
    if stage == "first_frame":
        producer.assert_not_awaited()
    else:
        producer.assert_awaited_once()


@pytest.mark.parametrize(
    "message",
    [
        None,
        [],
        "authenticate",
        {"type": "authenticate", "token": None},
        {"type": "authenticate", "token": 1},
        {"type": "authenticate", "token": {}},
        {"type": "authenticate", "token": "x" * 8193},
    ],
)
def test_websocket_rejects_malformed_auth_input(auth_api, message, monkeypatch):
    producer = AsyncMock()
    monkeypatch.setattr("backend.api.websocket.market", producer)
    with auth_api[0].websocket_connect("/ws/market") as ws:
        ws.send_json(message)
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008
    producer.assert_not_awaited()


def test_websocket_rejects_binary_auth_frame(auth_api, monkeypatch):
    producer = AsyncMock()
    monkeypatch.setattr("backend.api.websocket.market", producer)
    with auth_api[0].websocket_connect("/ws/market") as ws:
        ws.send_bytes(b"not a text authentication frame")
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1008
    producer.assert_not_awaited()


def test_websocket_disconnect_before_auth_is_quiet(auth_api, monkeypatch):
    producer = AsyncMock()
    monkeypatch.setattr("backend.api.websocket.market", producer)
    with auth_api[0].websocket_connect("/ws/market") as ws:
        ws.close()
    producer.assert_not_awaited()

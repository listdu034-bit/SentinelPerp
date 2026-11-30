"""WebSocket close reasons and rate-limited producer Redis errors."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from redis.exceptions import RedisError
from starlette.websockets import WebSocketDisconnect

from backend.api.auth import watch_socket_auth
from backend.api.observe import METRICS, WS_REASONS
from backend.api.pipeline import pipeline_status
from backend.api.websocket import broadcast, market, serve

TOKEN = "secret-token"


@pytest.fixture(autouse=True)
def clean_metrics():
    METRICS.reset()
    yield
    METRICS.reset()


def capture(monkeypatch):
    seen = []

    def info(event, **fields):
        seen.append({"event": event, **fields})

    monkeypatch.setattr("backend.api.websocket.log.info", info)
    return seen


async def hang(*_args):
    await asyncio.Event().wait()


def socket():
    return SimpleNamespace(
        state=SimpleNamespace(auth_token=TOKEN),
        close=AsyncMock(),
        send_json=AsyncMock(),
        app=SimpleNamespace(state=SimpleNamespace()),
    )


def patch_session(monkeypatch, *, heart=hang, recv=hang, auth=hang):
    monkeypatch.setattr(
        "backend.api.websocket.socket_user", AsyncMock(return_value=True)
    )
    monkeypatch.setattr("backend.api.websocket.watch_socket_auth", auth)
    monkeypatch.setattr("backend.api.websocket.heartbeat", heart)
    monkeypatch.setattr("backend.api.websocket.receive", recv)


def closed(seen):
    return [event for event in seen if event["event"] == "ws_closed"]


def assert_no_secrets(seen):
    text = str(seen)
    assert TOKEN not in text
    assert "redis://" not in text


async def finish(coro):
    return await asyncio.wait_for(coro, timeout=2)


async def test_pong_timeout_logs_reason_and_status_counters(monkeypatch):
    seen = capture(monkeypatch)

    async def timeout(*_args):
        raise TimeoutError

    patch_session(monkeypatch, heart=timeout)
    ws = socket()
    await finish(serve(ws, hang, endpoint="market"))
    event = closed(seen)[0]
    assert len(closed(seen)) == 1
    assert event["reason"] == "pong_timeout"
    assert event["endpoint"] == "market"
    assert "code" not in event
    assert event["duration_seconds"] >= 0
    assert_no_secrets(seen)
    ws.close.assert_awaited_once_with(code=1001)

    db = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=TimeoutError),
        fetch=AsyncMock(side_effect=TimeoutError),
    )
    redis = SimpleNamespace(get=AsyncMock(return_value=None))
    result = await pipeline_status(db, redis)
    assert result.api.ws_closed["pong_timeout"] == 1
    assert result.api.ws_reconnecting_sent == 0
    assert set(result.api.ws_closed) == set(WS_REASONS)
    others = [reason for reason in WS_REASONS if reason != "pong_timeout"]
    assert all(result.api.ws_closed[reason] == 0 for reason in others)


async def test_client_disconnect_includes_close_code(monkeypatch):
    seen = capture(monkeypatch)

    async def drop(*_args):
        raise WebSocketDisconnect(code=1005)

    patch_session(monkeypatch, recv=drop)
    await finish(serve(socket(), hang, symbols=["BTC-USDT-SWAP"], endpoint="trades"))
    event = closed(seen)[0]
    assert event["reason"] == "client_disconnect"
    assert event["endpoint"] == "trades"
    assert event["code"] == 1005
    assert_no_secrets(seen)
    assert METRICS.ws_closed["client_disconnect"] == 1


async def test_auth_expiry_wins_over_the_disconnect_it_causes(monkeypatch):
    seen = capture(monkeypatch)

    async def expired(_ws):
        return None

    async def drop(*_args):
        raise WebSocketDisconnect(code=1000)

    patch_session(monkeypatch, auth=expired, recv=drop)
    await finish(serve(socket(), hang, endpoint="market"))
    event = closed(seen)[0]
    assert len(closed(seen)) == 1
    assert event["reason"] == "auth_expired"
    assert event["endpoint"] == "market"
    assert "code" not in event
    assert_no_secrets(seen)


@pytest.mark.parametrize(
    ("error", "reason", "code", "error_type"),
    [
        (HTTPException(status_code=401), "auth_expired", 1008, None),
        (HTTPException(status_code=503), "auth_unavailable", 1013, "HTTPException"),
        (RedisError("redis://secret"), "auth_unavailable", 1013, "RedisError"),
    ],
)
async def test_watch_socket_auth_reports_why_it_closed(
    monkeypatch, error, reason, code, error_type
):
    seen = capture(monkeypatch)
    auth_logs = []

    def info(event, **fields):
        auth_logs.append({"event": event, **fields})

    async def sleep(_seconds):
        return None

    monkeypatch.setattr("backend.api.auth.log.info", info)
    monkeypatch.setattr("backend.api.auth.asyncio.sleep", sleep)
    patch_session(monkeypatch, auth=watch_socket_auth)
    ws = socket()
    ws.app.state.auth = SimpleNamespace(validate=AsyncMock(side_effect=error))
    ws.app.state.redis = SimpleNamespace(connection=lambda: object())
    await finish(serve(ws, hang, endpoint="market"))
    event = closed(seen)[0]
    assert len(closed(seen)) == 1
    assert event["reason"] == reason
    assert event["endpoint"] == "market"
    assert "code" not in event
    assert ws.close.await_args_list[0].kwargs["code"] == code
    assert ws.close.await_args_list[-1].kwargs["code"] == 1001
    if error_type is None:
        assert auth_logs == []
    else:
        assert auth_logs == [{"event": "ws_auth_unavailable", "error_type": error_type}]
    assert_no_secrets(seen)
    assert "redis://" not in str(auth_logs)
    assert METRICS.ws_closed[reason] == 1


async def test_producer_error_logs_exception_type_only(monkeypatch):
    seen = capture(monkeypatch)

    async def broken(_ws):
        raise RuntimeError("boom redis://secret")

    patch_session(monkeypatch)
    await finish(serve(socket(), broken, endpoint="trades"))
    event = closed(seen)[0]
    assert event["reason"] == "producer_error"
    assert event["error_type"] == "RuntimeError"
    assert event["endpoint"] == "trades"
    assert "code" not in event
    assert "boom" not in str(seen)
    assert_no_secrets(seen)


async def test_server_shutdown_is_swallowed(monkeypatch):
    seen = capture(monkeypatch)
    patch_session(monkeypatch)
    started = asyncio.Event()

    async def producer(_ws):
        started.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(serve(socket(), producer, endpoint="market"))
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    await asyncio.wait_for(task, timeout=2)
    event = closed(seen)[0]
    assert len(closed(seen)) == 1
    assert event["reason"] == "server_shutdown"
    assert "code" not in event
    assert_no_secrets(seen)
    assert METRICS.ws_closed["server_shutdown"] == 1


async def test_early_auth_and_symbol_failures_are_not_logged(monkeypatch):
    seen = capture(monkeypatch)
    deny = AsyncMock(return_value=False)
    monkeypatch.setattr("backend.api.websocket.socket_user", deny)
    ws = socket()
    await finish(serve(ws, hang, endpoint="market"))
    assert seen == []
    ws.close.assert_not_awaited()

    monkeypatch.setattr(
        "backend.api.websocket.socket_user", AsyncMock(return_value=True)
    )
    await finish(serve(ws, hang, symbols=["BAD"], endpoint="trades"))
    assert seen == []
    ws.close.assert_awaited_once_with(code=1008)
    assert METRICS.ws_closed == dict.fromkeys(WS_REASONS, 0)


class PubSub:
    def __init__(self, error):
        self.subscribe = AsyncMock(side_effect=error)
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.closed = True


def client(errors):
    pending = iter(errors)

    def pubsub():
        return PubSub(next(pending))

    redis = SimpleNamespace(pubsub=pubsub)
    ws = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(redis=SimpleNamespace(connection=lambda: redis))
        ),
        send_json=AsyncMock(),
    )
    return ws


def reconnecting(ws):
    return [call.args[0] for call in ws.send_json.await_args_list]


async def test_producer_redis_error_is_logged_once_per_ten_seconds(monkeypatch):
    seen = capture(monkeypatch)
    clock = {"t": 0.0}

    def now():
        return clock["t"]

    async def sleep(_delay):
        # Half the limit, so the third failure is the next one that may log.
        clock["t"] += 5

    monkeypatch.setattr("backend.api.websocket.monotonic", now)
    monkeypatch.setattr("backend.api.websocket.asyncio.sleep", sleep)
    trades = client(
        [
            RedisError("redis://secret"),
            RedisError("down"),
            RedisError("again"),
            asyncio.CancelledError(),
        ]
    )
    with pytest.raises(asyncio.CancelledError):
        await broadcast(trades, ["events:trade:BTC-USDT-SWAP"])
    assert reconnecting(trades) == [{"type": "reconnecting"}] * 3
    logs = [event for event in seen if event["event"] == "ws_producer_redis_error"]
    assert [event["error_type"] for event in logs] == ["RedisError", "RedisError"]
    assert "down" not in str(seen)
    assert_no_secrets(seen)
    assert METRICS.ws_reconnecting_sent == 3

    # The window is process-wide, so a market error inside it only counts.
    overview = client([RedisError("later"), asyncio.CancelledError()])
    with pytest.raises(asyncio.CancelledError):
        await market(overview)
    assert reconnecting(overview) == [{"type": "reconnecting"}]
    logged = [event for event in seen if event["event"] == "ws_producer_redis_error"]
    assert len(logged) == 2
    assert METRICS.ws_reconnecting_sent == 4

    clock["t"] = 20
    again = client([RedisError("later"), asyncio.CancelledError()])
    with pytest.raises(asyncio.CancelledError):
        await market(again)
    assert reconnecting(again) == [{"type": "reconnecting"}]
    logged = [
        event["error_type"]
        for event in seen
        if event["event"] == "ws_producer_redis_error"
    ]
    assert logged == ["RedisError", "RedisError", "RedisError"]
    assert METRICS.ws_reconnecting_sent == 5
    db = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=TimeoutError),
        fetch=AsyncMock(side_effect=TimeoutError),
    )
    result = await pipeline_status(
        db, SimpleNamespace(get=AsyncMock(return_value=None))
    )
    assert result.api.ws_reconnecting_sent == 5
    assert result.api.ws_closed == dict.fromkeys(WS_REASONS, 0)

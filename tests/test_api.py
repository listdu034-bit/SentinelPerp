"""Behavioral API tests independent of external services."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError as RedisConnectionError
from starlette.websockets import WebSocketDisconnect

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.api.routes.status import system_status
from backend.api.websocket import broadcast, heartbeat
from backend.config.settings import Settings

NOW = datetime(2026, 11, 1, tzinfo=timezone.utc)
TRADE = dict(
    time=NOW,
    exchange="OKX",
    symbol="BTC-USDT-SWAP",
    receipt_timestamp=NOW,
    trade_id="10",
    trade_count=1,
    price=Decimal("123.25"),
    quantity=Decimal("2"),
    side="buy",
)


class Database:
    def __init__(self):
        self.calls = []
        self.rows = [TRADE]

    @asynccontextmanager
    async def transaction(self, **kwargs):
        yield

    async def fetchval(self, sql, *args):
        self.calls.append((sql, args))
        return 1

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        return self.rows


@pytest.fixture(autouse=True)
def clean_inprogress_metric():
    """Instrumentator uses a process-global in-progress Gauge."""
    yield
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


@pytest.fixture
def api():
    limiter.reset()
    app = create_app(Settings(_env_file=None, api_docs_enabled=True))
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    db = Database()
    redis = SimpleNamespace(get=AsyncMock(return_value=None), set=AsyncMock())

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_redis] = lambda: redis
    app.state.catalog_lock = asyncio.Lock()
    app.state.discovery = SimpleNamespace(
        discover_instruments=AsyncMock(return_value={"BTC-USDT-SWAP", "ETH-USDT-SWAP"})
    )
    return app, db, redis


def test_trade_pagination_time_filters_and_serialization(api):
    app, db, _ = api
    client = TestClient(app)
    response = client.get(
        "/api/v1/trades/BTC-USDT-SWAP",
        params={
            "page": 2,
            "limit": 25,
            "start_time": "2026-10-31T00:00:00Z",
            "end_time": "2026-11-01T00:00:00Z",
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()
    assert (data["page"], data["size"], data["total"]) == (2, 25, 1)
    assert data["items"][0]["price"] == 123.25
    assert data["items"][0]["time"].endswith("Z")
    sql, args = db.calls[-1]
    assert "ORDER BY time DESC" in sql and "LIMIT 25 OFFSET 25" in sql
    assert args[0] == "BTC-USDT-SWAP" and len(args) == 3
    assert args[1].tzinfo is not None


@pytest.mark.parametrize(
    "query",
    [
        "size=1001",
        "limit=0",
        "page=0",
        "start_time=2026-11-01T00:00:00",
        "start_time=2026-11-02T00:00:00Z&end_time=2026-11-01T00:00:00Z",
    ],
)
def test_reject_invalid_ranges_and_pagination(api, query):
    response = TestClient(api[0]).get(f"/api/v1/trades/BTC-USDT-SWAP?{query}")
    assert response.status_code == 422
    assert "error" in response.json()


@pytest.mark.parametrize(
    "interval, table",
    [
        ("1m", "candles"),
        ("5m", "candles_5m"),
        ("1h", "candles_1h"),
        ("1d", "candles_1d"),
    ],
)
def test_candle_table_routing(api, interval, table):
    app, db, _ = api
    db.rows = [
        dict(
            time=NOW,
            symbol="BTC-USDT-SWAP",
            exchange="OKX",
            interval=interval,
            open=1,
            high=2,
            low=1,
            close=2,
            volume=5,
        )
    ]
    response = TestClient(app).get(f"/api/v1/candles/BTC-USDT-SWAP?interval={interval}")
    assert response.status_code == 200, response.text
    assert f"FROM {table} WHERE" in db.calls[-1][0]
    assert response.json()["size"] == 50


@pytest.mark.parametrize(
    "resource, extra",
    [
        ("funding", {"funding_rate": "0.001"}),
        ("open-interest", {"open_interest": "100"}),
        (
            "liquidations",
            {"liquidation_id": "1", "side": "buy", "price": 10, "quantity": 2},
        ),
    ],
)
def test_other_histories(api, resource, extra):
    app, db, _ = api
    db.rows = [dict(time=NOW, symbol="BTC-USDT-SWAP", exchange="OKX", **extra)]
    response = TestClient(app).get(f"/api/v1/{resource}/BTC-USDT-SWAP")
    assert response.status_code == 200, response.text
    assert response.json()["total"] == 1


def test_quality_filters_and_summary(api):
    app, db, _ = api
    db.rows = [
        dict(
            time=NOW,
            symbol="BTC-USDT-SWAP",
            data_type="trade",
            event_id="00000000-0000-0000-0000-000000000001",
            issue_type="gap",
            severity="error",
            details='{"missing":2}',
        )
    ]
    client = TestClient(app)
    response = client.get(
        "/api/v1/quality/logs?symbol=BTC-USDT-SWAP&issue_type=gap&severity=error"
    )
    assert response.status_code == 200, response.text
    assert response.json()["items"][0]["details"] == {"missing": 2}
    assert db.calls[-1][1] == ("BTC-USDT-SWAP", "gap", "error")
    db.rows = [
        dict(symbol="BTC-USDT-SWAP", issue_type="gap", count=3),
        dict(symbol="ETH-USDT-SWAP", issue_type="gap", count=1),
    ]
    assert client.get("/api/v1/quality/summary").json() == {
        "by_symbol": {"BTC-USDT-SWAP": 3, "ETH-USDT-SWAP": 1},
        "by_issue_type": {"gap": 4},
        "integrity": {},
    }


def test_instrument_search_cache(api):
    app, _, redis = api
    client = TestClient(app)
    response = client.get("/api/v1/instruments?symbol=btc")
    assert response.status_code == 200, response.text
    assert response.json()["total"] == 1
    cached = redis.set.call_args.args[1]
    redis.get.return_value = cached
    assert client.get("/api/v1/instruments").json()["total"] == 2
    app.state.discovery.discover_instruments.assert_awaited_once()


def test_docs_metrics_cors_health_rate_limit(api):
    client = TestClient(api[0])
    assert client.get("/docs").status_code == 200
    assert client.get("/redoc").status_code == 200
    assert client.get("/metrics").status_code == 200
    assert client.get("/health").json() == {"status": "ok"}
    response = client.options(
        "/api/v1/instruments",
        headers={
            "Origin": "http://localhost:3000",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert response.headers["access-control-allow-origin"] == "http://localhost:3000"
    for _ in range(101):
        response = client.get("/health")
    assert response.status_code == 429


def test_readiness_and_dependency_errors(api):
    app, _, _ = api
    redis = SimpleNamespace(ping=AsyncMock(return_value=True))
    app.state.redis = SimpleNamespace(connection=lambda: redis)
    app.state.database = SimpleNamespace(
        pool=SimpleNamespace(fetchval=AsyncMock(return_value=1))
    )
    client = TestClient(app, raise_server_exceptions=False)
    assert client.get("/health/detailed").status_code == 200
    redis.ping.side_effect = RedisConnectionError("secret connection string")
    response = client.get("/health/detailed")
    assert response.status_code == 503 and response.json()["redis"] is False

    async def failing_db():
        raise RedisConnectionError("secret connection string")
        yield

    app.dependency_overrides[get_db] = failing_db
    response = client.get("/api/v1/trades/BTC-USDT-SWAP")
    assert response.status_code == 503 and "secret" not in response.text


async def test_status_cache_and_score():
    db = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[{"name": "trades", "count": 3590000, "bytes": 8192}]
        ),
        fetchval=AsyncMock(return_value=2),
    )
    redis = SimpleNamespace(
        get=AsyncMock(return_value=None),
        set=AsyncMock(),
        info=AsyncMock(return_value={"used_memory": 1024}),
        dbsize=AsyncMock(return_value=5),
    )
    result = await system_status(db, redis)
    assert result.quality_score is None
    assert result.database["connections"] == 2
    assert result.collection["trades"]["count"] == 3590000
    assert "FROM quality_logs" not in db.fetch.call_args.args[0]
    assert db.fetch.call_args.kwargs["timeout"] < 1
    redis.get.return_value = result.model_dump_json()
    await system_status(db, redis)
    assert db.fetch.await_count == 1


async def test_status_timeout_returns_partial_status():
    db = SimpleNamespace(fetch=AsyncMock(side_effect=TimeoutError))
    redis = SimpleNamespace(get=AsyncMock(return_value=None))
    result = await system_status(db, redis)
    assert result.database["degraded"] is True
    assert result.quality_score is None


async def test_market_top_twenty():
    from backend.api.routes.status import market_snapshot

    db = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[
                {
                    "symbol": "BTC-USDT-SWAP",
                    "change_percent": 5,
                    "ranking": "gainer",
                    "last_price": 70204.6,
                    "volume_24h": 4443.8,
                },
                {
                    "symbol": "ETH-USDT-SWAP",
                    "change_percent": None,
                    "ranking": "loser",
                    "last_price": None,
                    "volume_24h": None,
                },
            ]
        )
    )
    db.transaction = MagicMock(return_value=AsyncMock())
    db.execute = AsyncMock()
    status = {
        "time": NOW.isoformat(),
        "collection": {},
        "redis": {},
        "database": {},
        "quality_score": None,
    }
    redis = SimpleNamespace(
        get=AsyncMock(side_effect=[None, json.dumps(status)]), set=AsyncMock()
    )
    result = await market_snapshot(db, redis)
    assert result["gainers"][0]["change_percent"] == 5
    assert result["gainers"][0]["last_price"] == 70204.6
    assert result["gainers"][0]["volume_24h"] == 4443.8
    assert result["losers"][0]["last_price"] is None
    assert result["losers"][0]["volume_24h"] is None
    assert result["losers"][0]["change_percent"] is None
    assert redis.get.call_args_list[0].args == ("api:market:v4",)
    assert redis.set.call_args.args[0] == "api:market:v4"
    sql = db.fetch.call_args.args[0]
    assert sql.count("LIMIT 20") == 2
    assert "interval '24 hours'" in sql
    assert "last(close,time) AS last_price" in sql
    assert "sum(volume) AS volume_24h" in sql
    assert db.fetch.call_args.kwargs["timeout"] == 5


class PubSub:
    def __init__(self):
        self.closed = False
        self.subscribe = AsyncMock()
        self.get_message = AsyncMock(
            side_effect=[{"type": "message", "data": json.dumps(TRADE, default=str)}]
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.closed = True


def test_websocket_multi_symbol_and_cleanup(api):
    app, _, _ = api
    pubsub = PubSub()

    # Block after one event until the client disconnects and the task is cancelled.
    async def message(**kwargs):
        if not getattr(pubsub, "sent", False):
            pubsub.sent = True
            return {"type": "message", "data": json.dumps(TRADE, default=str)}
        await asyncio.Event().wait()

    pubsub.get_message.side_effect = message
    app.state.auth.validate = AsyncMock(return_value={"sub": "operator"})
    app.state.redis = SimpleNamespace(
        connection=lambda: SimpleNamespace(pubsub=lambda: pubsub)
    )
    with TestClient(app).websocket_connect(
        "/ws/trades/BTC-USDT-SWAP,ETH-USDT-SWAP"
    ) as ws:
        ws.send_json({"type": "authenticate", "token": "business-test"})
        assert ws.receive_json()["type"] == "subscribed"
        assert ws.receive_json()["data"]["trade_id"] == "10"
    assert pubsub.closed
    assert pubsub.subscribe.call_args.args == (
        "events:trade:BTC-USDT-SWAP",
        "events:trade:ETH-USDT-SWAP",
    )


def test_websocket_reject_invalid_symbol_and_origin(api):
    api[0].state.auth.validate = AsyncMock(return_value={"sub": "operator"})
    api[0].state.redis = SimpleNamespace(connection=lambda: None)
    for path, headers in [
        ("/ws/trades/INVALID", {}),
        ("/ws/market", {"origin": "https://untrusted.example"}),
    ]:
        with pytest.raises(WebSocketDisconnect) as error:
            with TestClient(api[0]).websocket_connect(path, headers=headers) as ws:
                ws.send_json({"type": "authenticate", "token": "business-test"})
                ws.receive_json()
        assert error.value.code == 1008


async def test_heartbeat_timeout(monkeypatch):
    async def sleep(_):
        pass

    monkeypatch.setattr("backend.api.websocket.asyncio.sleep", sleep)
    ws = SimpleNamespace(send_json=AsyncMock())
    pong = SimpleNamespace(clear=lambda: None, wait=AsyncMock(side_effect=TimeoutError))
    with pytest.raises(TimeoutError):
        await heartbeat(ws, pong)
    ws.send_json.assert_awaited_once_with({"type": "ping"})


async def test_redis_resubscription(monkeypatch):
    async def sleep(_):
        pass

    monkeypatch.setattr("backend.api.websocket.asyncio.sleep", sleep)
    first, second = PubSub(), PubSub()
    first.get_message.side_effect = RedisConnectionError()
    second.get_message.side_effect = asyncio.CancelledError()
    redis = SimpleNamespace(pubsub=lambda: next(subscriptions))
    subscriptions = iter([first, second])
    ws = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(redis=SimpleNamespace(connection=lambda: redis))
        ),
        send_json=AsyncMock(),
    )
    with pytest.raises(asyncio.CancelledError):
        await broadcast(ws, ["events:trade:BTC-USDT-SWAP"])
    assert first.closed and second.closed
    assert {"type": "reconnecting"} in [c.args[0] for c in ws.send_json.call_args_list]


@pytest.mark.parametrize("path", ["/api/v1/market", "/api/v1/market/snapshot"])
def test_market_http_paths_share_snapshot(api, monkeypatch, path):
    snapshot = {"type": "market", "gainers": [], "losers": [], "status": {}}
    handler = AsyncMock(return_value=snapshot)
    monkeypatch.setattr("backend.api.routes.status.market_snapshot", handler)
    response = TestClient(api[0]).get(path)
    assert response.status_code == 200
    assert response.json() == snapshot
    handler.assert_awaited_once()


def test_mark_index_history_nullable_index_and_auth(api):
    app, db, _ = api
    db.rows = [
        dict(
            time=NOW,
            symbol="BTC-USDT-SWAP",
            exchange="OKX",
            mark_price=123.25,
            index_price=None,
            mark_timestamp=NOW,
            index_timestamp=None,
            receipt_timestamp=NOW,
        )
    ]
    client = TestClient(app)
    response = client.get("/api/v1/mark-index/BTC-USDT-SWAP")
    assert response.status_code == 200, response.text
    assert response.json()["items"][0]["index_price"] is None
    assert response.json()["items"][0]["mark_price"] == 123.25
    assert "FROM mark_index_prices" in db.calls[-1][0]
    app.dependency_overrides.pop(current_user)
    assert client.get("/api/v1/mark-index/BTC-USDT-SWAP").status_code == 401


def test_integrity_incidents_are_separate_from_symbol_quality(api):
    app, db, _ = api
    db.rows = [
        dict(data_type="trade", symbol="BTC-USDT-SWAP", issue_type="gap", count=3),
        dict(
            data_type="integrity",
            symbol="__system__",
            issue_type="integrity_missing_features",
            count=2,
        ),
    ]
    result = TestClient(app).get("/api/v1/quality/summary").json()
    assert result["by_symbol"] == {"BTC-USDT-SWAP": 3}
    assert result["by_issue_type"] == {"gap": 3}
    assert result["integrity"] == {"integrity_missing_features": 2}


def test_pipeline_route_and_auth(api):
    app, db, _ = api
    db.fetchrow = AsyncMock(
        return_value={
            "latest_minute": None,
            "latest_final_minute": None,
            "provisional_rows": 0,
        }
    )
    client = TestClient(app)
    response = client.get("/api/v1/status/pipeline")
    assert response.status_code == 200, response.text
    assert response.json()["collector"] is None
    assert response.json()["window_rows"] is None
    assert not response.json()["degraded"]
    del app.dependency_overrides[current_user]
    assert client.get("/api/v1/status/pipeline").status_code == 401


@pytest.mark.parametrize("hide", [False, True])
def test_quality_logs_new_filters_keep_legacy_contract(api, hide):
    app, db, _ = api
    db.rows = [
        dict(
            time=NOW,
            symbol="BTC-USDT-SWAP",
            data_type="trade",
            event_id="00000000-0000-0000-0000-000000000002",
            issue_type="staleness",
            severity="warning",
            details={},
        )
    ]
    response = TestClient(app).get(
        "/api/v1/quality/logs",
        params={
            "data_type": "trade",
            "hide_trade_silence": hide,
            "start_time": "2026-10-31T00:00:00Z",
            "size": 20,
        },
    )
    assert response.status_code == 200, response.text
    sql, args = db.calls[-1]
    assert "data_type = $2" in sql
    assert args == (datetime(2026, 10, 31, tzinfo=timezone.utc), "trade")
    assert ("details ? 'silence_seconds'" in sql) == hide
    db.calls.clear()
    assert TestClient(app).get("/api/v1/quality/logs").status_code == 200
    assert "silence_seconds" not in db.calls[-1][0]
    assert db.calls[-1][1] == ()


def test_quality_overview_route_requires_auth_and_uses_v1_contract(api, monkeypatch):
    from backend.api.routes import quality
    from backend.api.schemas import QualityOverview

    app, _, _ = api
    build = AsyncMock(return_value=QualityOverview(time=NOW, degraded=True))
    monkeypatch.setattr(quality, "quality_overview", build)
    client = TestClient(app)
    response = client.get("/api/v1/quality/overview")
    assert response.status_code == 200, response.text
    assert response.json()["integrity"] == {"runs": None, "latest": None}
    assert response.json()["queue"] is None and response.json()["events"] is None
    build.assert_awaited_once()
    del app.dependency_overrides[current_user]
    assert client.get("/api/v1/quality/overview").status_code == 401


def test_quality_overview_route_returns_the_liquidation_queue(api, monkeypatch):
    from backend.api.routes import quality
    from backend.api.schemas import (
        BasisQueue,
        CVDQueue,
        FeatureQueue,
        LiquidationQueue,
        QualityOverview,
        RecomputeQueue,
    )

    app, _, _ = api
    overview = QualityOverview(
        time=NOW,
        queue=RecomputeQueue(
            feature=FeatureQueue(
                symbols=1,
                minutes=2,
                oldest_minute=NOW,
                oldest_pending_since=NOW,
            ),
            basis=BasisQueue(rows=0, oldest=None),
            cvd=CVDQueue(rows=0, oldest_day=None),
            liquidation=LiquidationQueue(rows=4, oldest_pending_since=NOW),
        ),
    )
    monkeypatch.setattr(quality, "quality_overview", AsyncMock(return_value=overview))
    response = TestClient(app).get("/api/v1/quality/overview")
    assert response.status_code == 200, response.text
    body = response.json()["queue"]["liquidation"]
    assert body["rows"] == 4
    assert body["oldest_pending_since"] == "2026-11-01T00:00:00Z"

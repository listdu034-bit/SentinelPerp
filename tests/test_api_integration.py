"""Opt-in API checks against a dedicated initialized TimescaleDB and Redis."""

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.config.settings import Settings
from backend.storage.models import (
    Candle,
    FundingRate,
    Liquidation,
    MarkIndexPrice,
    OpenInterest,
    QualityLog,
    Trade,
)
from backend.storage.redis_client import RedisClient
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not (os.getenv("TEST_DATABASE_URL") and os.getenv("TEST_REDIS_URL")),
    reason="Requires dedicated TimescaleDB and Redis test services",
)


def test_api_real_database_and_redis_broadcast():
    settings = Settings(
        _env_file=None,
        api_auth_username="integration-operator",
        api_auth_password=uuid4().hex,
        api_jwt_secret=uuid4().hex + uuid4().hex,
        database_url=os.environ["TEST_DATABASE_URL"],
        redis_url=os.environ["TEST_REDIS_URL"],
        write_retry_attempts=1,
        m2_scheduler_enabled=False,  # Keep API regression independent of OKX jobs.
    )
    symbol = f"TEST{uuid4().hex.upper()}-USDT-SWAP"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=10
    )
    common = dict(time=now, receipt_timestamp=now, symbol=symbol)
    trade = Trade(**common, trade_id="1", price="123.125", quantity=2, side="buy")

    async def seed():
        database, redis = TimescaleClient(settings), RedisClient(settings)
        await database.connect()
        await redis.connect()
        try:
            await database.insert_batch(
                [
                    trade,
                    trade.model_copy(
                        update={"trade_id": "2", "time": now + timedelta(seconds=1)}
                    ),
                    Candle(**common, open=100, high=130, low=99, close=125, volume=2),
                    FundingRate(**common, funding_rate="0.0001"),
                    MarkIndexPrice(
                        **common,
                        mark_price=123,
                        index_price=122,
                        mark_timestamp=now,
                        index_timestamp=now,
                    ),
                    OpenInterest(**common, open_interest=100),
                    Liquidation(
                        **common, liquidation_id="1", side="sell", quantity=1, price=120
                    ),
                    QualityLog(
                        time=now, symbol=symbol, data_type="trade", issue_type="gap"
                    ),
                ]
            )
            async with database.pool.acquire() as db:
                for view in ("candles_5m", "candles_1h", "candles_1d"):
                    await db.execute(
                        f"CALL refresh_continuous_aggregate('{view}', "
                        "$1::timestamptz, $2::timestamptz)",
                        now - timedelta(days=3),
                        now + timedelta(days=2),
                    )
                # Status reads pg_class estimates; refresh them after seeding.
                for table in (
                    "trades",
                    "candles",
                    "funding_rates",
                    "mark_index_prices",
                    "open_interest",
                    "liquidations",
                    "quality_logs",
                ):
                    await db.execute(f"ANALYZE {table}")
            await redis.connection().delete("api:status")
            await redis.connection().set(
                "api:instruments",
                json.dumps(
                    [{"symbol": symbol, "time": now.isoformat(), "exchange": "OKX"}]
                ),
                ex=60,
            )
        finally:
            await redis.close()
            await database.close()

    async def cleanup():
        database, redis = TimescaleClient(settings), RedisClient(settings)
        await database.connect()
        await redis.connect()
        try:
            async with database.pool.acquire() as db:
                for table in (
                    "trades",
                    "candles",
                    "funding_rates",
                    "mark_index_prices",
                    "open_interest",
                    "liquidations",
                    "quality_logs",
                ):
                    await db.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
            await redis.connection().delete(
                "api:status", "api:instruments", f"latest:trade:{symbol}"
            )
        finally:
            await redis.close()
            await database.close()

    asyncio.run(seed())
    limiter.reset()
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            login = client.post(
                "/auth/jwt/login",
                data={
                    "username": settings.api_auth_username,
                    "password": settings.api_auth_password.get_secret_value(),
                },
            )
            assert login.status_code == 200, login.text
            token = login.json()["access_token"]
            client.headers["Authorization"] = f"Bearer {token}"
            assert client.get("/health/detailed").status_code == 200
            price = client.get(f"/api/v1/mark-index/{symbol}")
            assert price.status_code == 200, price.text
            assert price.json()["items"][0]["mark_price"] == 123
            for resource in ("trades", "funding", "open-interest", "liquidations"):
                response = client.get(f"/api/v1/{resource}/{symbol}")
                assert response.status_code == 200, response.text
                assert response.json()["total"] >= 1
            result = client.get(f"/api/v1/trades/{symbol}?size=1&page=2").json()
            assert result["total"] == 2 and result["items"][0]["trade_id"] == "1"
            assert result["items"][0]["price"] == 123.125
            for interval in ("1m", "5m", "1h", "1d"):
                response = client.get(f"/api/v1/candles/{symbol}?interval={interval}")
                assert response.status_code == 200, response.text
                assert response.json()["items"][0]["close"] == 125
            assert (
                client.get(f"/api/v1/instruments?symbol={symbol}").json()["total"] == 1
            )
            assert (
                client.get(f"/api/v1/quality/logs?symbol={symbol}").json()["total"] == 1
            )
            assert symbol in client.get("/api/v1/quality/summary").json()["by_symbol"]
            response = client.get("/api/v1/status")
            assert response.status_code == 200, response.text
            assert response.json()["database"]["table_bytes"]["trades"] > 0
            with client.websocket_connect(f"/ws/trades/{symbol}") as ws:
                ws.send_json({"type": "authenticate", "token": token})
                assert ws.receive_json()["type"] == "subscribed"
                client.portal.call(app.state.redis.set_latest, "trade", trade)
                event = ws.receive_json()
                assert event["type"] == "trade" and event["data"]["price"] == 123.125
            with client.websocket_connect("/ws/market") as ws:
                ws.send_json({"type": "authenticate", "token": token})
                snapshot = ws.receive_json()
                assert snapshot["type"] == "market"
                assert "status" in snapshot and len(snapshot["gainers"]) <= 20
            metrics_response = client.get("/metrics")
            assert metrics_response.status_code == 200
            metrics = metrics_response.text
            assert (
                "http_requests_total" in metrics
                and "http_requests_inprogress" in metrics
            )
            assert client.post("/auth/jwt/logout").status_code == 204
    finally:
        # The middleware owns a process-global gauge; release it before the
        # next test creates an app, as the unit-test fixtures already do.
        collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
        if collector is not None:
            REGISTRY.unregister(collector)
        asyncio.run(cleanup())


async def test_pipeline_status_sql_round_trip():
    """Tiny private temp table exercises the actual bounded aggregate SQL."""
    import asyncpg
    from test_pipeline_status import Redis

    from backend.api.pipeline import SOURCES, pipeline_status
    from backend.api.schemas import PipelineStatusResponse

    db = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    final = now - timedelta(minutes=7)
    try:
        columns = [column for column, _ in SOURCES.values()]
        await db.execute(
            "CREATE TEMP TABLE market_features_1m (time timestamptz,"
            "symbol text,is_final boolean,quality double precision,"
            + ",".join(column + " text" for column in columns)
            + ")"
        )
        records = []
        for symbol in ("VALID", "ZERO"):
            for i in range(60):
                states = []
                for key in SOURCES:
                    state = "OBSERVED" if key == "liq" else "VALID"
                    if symbol == "ZERO" and key in {"trade", "obi"}:
                        state = "ZERO"
                    elif symbol == "ZERO" and key == "liq":
                        state = "NONE_OBSERVED"
                    elif symbol == "VALID" and key == "book" and i == 59:
                        state = "MISSING"
                    elif symbol == "VALID" and key == "funding" and i == 58:
                        state = None
                    states.append(state)
                records.append(
                    (final - timedelta(minutes=59 - i), symbol, True, 1, *states)
                )
        await db.executemany(
            "INSERT INTO market_features_1m VALUES ("
            + ",".join(f"${i}" for i in range(1, len(columns) + 5))
            + ")",
            records,
        )
        result = await pipeline_status(db, Redis(), now)
        assert not result.degraded
        assert result.expected_symbols == 2
        assert result.window_rows == result.window_final_rows == 120
        assert len(result.minutes) == 60 and len(result.hours) == 24
        assert result.sources["trade"] == {"VALID": 60, "ZERO": 60}
        assert result.sources["liq"] == {"OBSERVED": 60, "NONE_OBSERVED": 60}
        assert result.sources["book"]["MISSING"] == 1
        assert result.minutes[-1].non_valid["book"] == 1
        decoded = PipelineStatusResponse.model_validate_json(result.model_dump_json())
        assert decoded == result
        assert result.sources["funding"]["NULL"] == 1
    finally:
        await db.close()  # Drops the private temp table; no shared rows modified.

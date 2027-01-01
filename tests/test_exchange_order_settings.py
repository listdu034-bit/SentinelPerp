"""API and PostgreSQL tests for per-exchange order settings."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import asyncpg
import httpx
import pytest
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.main import create_app
from backend.config.settings import Settings

EXCHANGES_URL = "/api/exchanges"
VALID_PAYLOAD = {"max_orders": 5, "order_usdt": 100.5, "leverage": 10}


def _clear_inprogress_collector() -> None:
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def _build_app(tmp_path, *, authenticated: bool = True, database=None):
    _clear_inprogress_collector()
    app = create_app(
        Settings(
            _env_file=None,
            ai_settings_dir=str(tmp_path),
            m2_scheduler_enabled=False,
        )
    )
    if authenticated:
        app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    if database is not None:
        app.state.database = database
    return app


@pytest.fixture
async def no_db_client(tmp_path):
    app = _build_app(tmp_path)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            yield client, app
    finally:
        _clear_inprogress_collector()


async def test_order_settings_requires_authentication(tmp_path):
    app = _build_app(tmp_path, authenticated=False)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            res = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json=VALID_PAYLOAD,
            )
            assert res.status_code == 401
    finally:
        _clear_inprogress_collector()


@pytest.mark.parametrize(
    ("exchange_id", "env"),
    [
        ("bybit", "live"),
        ("bitget", "live"),
        ("unknown", "live"),
        ("okx", "demo"),
        ("binance", "testnet"),
    ],
)
async def test_order_settings_unsupported_or_unknown_returns_404(
    no_db_client, exchange_id, env
):
    client, _ = no_db_client
    res = await client.put(
        f"{EXCHANGES_URL}/{exchange_id}/order-settings/{env}",
        json=VALID_PAYLOAD,
    )
    assert res.status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "leverage": 5},
        {"max_orders": 3, "order_usdt": 100},
        {"max_orders": 3, "order_usdt": 100, "leverage": 5, "extra": 1},
        {"max_orders": True, "order_usdt": 100, "leverage": 5},
        {"max_orders": False, "order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "order_usdt": True, "leverage": 5},
        {"max_orders": 3, "order_usdt": False, "leverage": 5},
        {"max_orders": 3, "order_usdt": 100, "leverage": True},
        {"max_orders": 3, "order_usdt": 100, "leverage": False},
        {"max_orders": 3.5, "order_usdt": 100, "leverage": 5},
        {"max_orders": 3.0, "order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "order_usdt": 100, "leverage": 5.5},
        {"max_orders": 3, "order_usdt": 100, "leverage": 5.0},
        {"max_orders": "3", "order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "order_usdt": "100", "leverage": 5},
        {"max_orders": 3, "order_usdt": 100, "leverage": "5"},
        {"max_orders": 3, "order_usdt": "NaN", "leverage": 5},
        {"max_orders": 3, "order_usdt": "Infinity", "leverage": 5},
        {"max_orders": None, "order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "order_usdt": None, "leverage": 5},
        {"max_orders": 3, "order_usdt": 100, "leverage": None},
    ],
)
async def test_order_settings_rejects_wrong_types_missing_and_extra(
    no_db_client, payload
):
    client, _ = no_db_client
    res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        json=payload,
    )
    assert res.status_code == 422


@pytest.mark.parametrize(
    "raw_body",
    [
        b'{"max_orders": 3, "order_usdt": NaN, "leverage": 5}',
        b'{"max_orders": 3, "order_usdt": Infinity, "leverage": 5}',
        b'{"max_orders": 3, "order_usdt": -Infinity, "leverage": 5}',
    ],
)
async def test_order_settings_rejects_raw_non_finite_json(no_db_client, raw_body):
    client, _ = no_db_client
    res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    assert res.status_code == 422


@pytest.mark.parametrize(
    "payload",
    [
        {"max_orders": 0, "order_usdt": 100, "leverage": 5},
        {"max_orders": -1, "order_usdt": 100, "leverage": 5},
        {"max_orders": 101, "order_usdt": 100, "leverage": 5},
        {"max_orders": 3, "order_usdt": 0, "leverage": 5},
        {"max_orders": 3, "order_usdt": -1, "leverage": 5},
        {"max_orders": 3, "order_usdt": -0.01, "leverage": 5},
        {"max_orders": 3, "order_usdt": 1000000.01, "leverage": 5},
        {"max_orders": 3, "order_usdt": 1000001, "leverage": 5},
        {"max_orders": 3, "order_usdt": 100, "leverage": 0},
        {"max_orders": 3, "order_usdt": 100, "leverage": -2},
        {"max_orders": 3, "order_usdt": 100, "leverage": 126},
    ],
)
async def test_order_settings_rejects_out_of_range_limits(no_db_client, payload):
    client, _ = no_db_client
    res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        json=payload,
    )
    assert res.status_code == 422


async def test_order_settings_database_unavailable_and_missing_table(no_db_client):
    client, app = no_db_client

    # Pool absent -> GET still returns exchanges with order_settings_available=False.
    res = await client.get(EXCHANGES_URL)
    assert res.status_code == 200
    listed = res.json()
    assert len(listed) == 4
    for item in listed:
        assert item["order_settings_available"] is False
        assert item["order_settings"] == {"live": None}

    put_res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        json=VALID_PAYLOAD,
    )
    assert put_res.status_code == 503

    # Missing table (UndefinedTableError) -> GET still answers with available=False.
    class _MissingTableConn:
        async def fetch(self, *args, **kwargs):
            raise asyncpg.UndefinedTableError("exchange_order_settings does not exist")

        async def fetchrow(self, *args, **kwargs):
            raise asyncpg.UndefinedTableError("exchange_order_settings does not exist")

    @asynccontextmanager
    async def acquire_missing(*, timeout):
        yield _MissingTableConn()

    app.state.database = SimpleNamespace(pool=SimpleNamespace(acquire=acquire_missing))
    res = await client.get(EXCHANGES_URL)
    assert res.status_code == 200
    for item in res.json():
        assert item["order_settings_available"] is False
        assert item["order_settings"] == {"live": None}
    put_res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        json=VALID_PAYLOAD,
    )
    assert put_res.status_code == 503

    # Pool acquire timeout -> GET still answers with available=False, PUT -> 503.
    @asynccontextmanager
    async def acquire_timeout(*, timeout):
        raise TimeoutError("timed out")
        yield

    app.state.database = SimpleNamespace(pool=SimpleNamespace(acquire=acquire_timeout))
    res = await client.get(EXCHANGES_URL)
    assert res.status_code == 200
    for item in res.json():
        assert item["order_settings_available"] is False
    put_res = await client.put(
        f"{EXCHANGES_URL}/okx/order-settings/live",
        json=VALID_PAYLOAD,
    )
    assert put_res.status_code == 503


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Requires disposable TimescaleDB",
)
async def test_order_settings_save_read_separate_exchanges_and_limits_db(tmp_path):
    pool = await asyncpg.create_pool(
        os.environ["TEST_DATABASE_URL"],
        min_size=1,
        max_size=3,
    )
    app = _build_app(tmp_path, database=SimpleNamespace(pool=pool))
    try:
        await pool.execute("DELETE FROM exchange_order_settings")
        bot_before = await pool.fetchval("SELECT count(*) FROM trade_bot_settings")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            # Empty table -> available=True and null settings (never defaults).
            initial = await client.get(EXCHANGES_URL)
            assert initial.status_code == 200
            assert initial.headers["cache-control"] == "no-store"
            by_id = {row["id"]: row for row in initial.json()}
            for ex_id in ("okx", "binance", "bybit", "bitget"):
                assert by_id[ex_id]["order_settings_available"] is True
                assert by_id[ex_id]["order_settings"] == {"live": None}

            # Save OKX live settings.
            okx_save = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json={"max_orders": 5, "order_usdt": 100.5, "leverage": 10},
            )
            assert okx_save.status_code == 200
            assert okx_save.headers["cache-control"] == "no-store"
            okx_row = okx_save.json()
            assert okx_row["max_orders"] == 5
            assert okx_row["order_usdt"] == 100.5
            assert okx_row["leverage"] == 10
            assert isinstance(okx_row["updated_at"], str)

            # Read back: OKX populated, Binance still null.
            after_okx = {
                row["id"]: row for row in (await client.get(EXCHANGES_URL)).json()
            }
            assert after_okx["okx"]["order_settings"]["live"] == okx_row
            assert after_okx["binance"]["order_settings"]["live"] is None

            # Save Binance live settings separately.
            bn_save = await client.put(
                f"{EXCHANGES_URL}/binance/order-settings/live",
                json={"max_orders": 2, "order_usdt": 50, "leverage": 3},
            )
            assert bn_save.status_code == 200
            bn_row = bn_save.json()
            assert bn_row["max_orders"] == 2
            assert bn_row["order_usdt"] == 50.0
            assert bn_row["leverage"] == 3

            after_both = {
                row["id"]: row for row in (await client.get(EXCHANGES_URL)).json()
            }
            assert after_both["okx"]["order_settings"]["live"] == okx_row
            assert after_both["binance"]["order_settings"]["live"] == bn_row

            # Upsert boundary minimums on OKX and boundary maximums on Binance.
            okx_min = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json={"max_orders": 1, "order_usdt": 0.01, "leverage": 1},
            )
            assert okx_min.status_code == 200
            assert okx_min.json()["max_orders"] == 1
            assert okx_min.json()["order_usdt"] == 0.01
            assert okx_min.json()["leverage"] == 1

            bn_max = await client.put(
                f"{EXCHANGES_URL}/binance/order-settings/live",
                json={"max_orders": 100, "order_usdt": 1000000, "leverage": 125},
            )
            assert bn_max.status_code == 200
            assert bn_max.json()["max_orders"] == 100
            assert bn_max.json()["order_usdt"] == 1000000.0
            assert bn_max.json()["leverage"] == 125

            after_upsert = {
                row["id"]: row for row in (await client.get(EXCHANGES_URL)).json()
            }
            assert after_upsert["okx"]["order_settings"]["live"] == okx_min.json()
            assert after_upsert["binance"]["order_settings"]["live"] == bn_max.json()

        assert await pool.fetchval("SELECT count(*) FROM exchange_order_settings") == 2
        bot_after = await pool.fetchval("SELECT count(*) FROM trade_bot_settings")
        assert bot_after == bot_before

        # Verify PostgreSQL CHECK and NOT NULL constraints directly.
        for bad_sql in (
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 0, 10, 1)",
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 101, 10, 1)",
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 1, 0, 1)",
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 1, 1000000.01, 1)",
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 1, 10, 0)",
            "INSERT INTO exchange_order_settings(exchange, env, max_orders, "
            "order_usdt, leverage) VALUES ('test', 'live', 1, 10, 126)",
        ):
            with pytest.raises(asyncpg.CheckViolationError):
                await pool.execute(bad_sql)

        with pytest.raises(asyncpg.NotNullViolationError):
            await pool.execute(
                "INSERT INTO exchange_order_settings(exchange, env) "
                "VALUES ('test', 'live')"
            )
    finally:
        await pool.execute("DELETE FROM exchange_order_settings")
        await pool.close()
        _clear_inprogress_collector()

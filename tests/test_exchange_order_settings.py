"""API and PostgreSQL tests for per-exchange order settings."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import httpx
import pytest
from prometheus_client import REGISTRY
from pydantic import SecretStr

from backend.api.auth import current_user
from backend.api.main import create_app
from backend.api.routes.exchange import ORDERS_HEARTBEAT_REDIS_KEY
from backend.config.settings import Settings
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.registry import EXCHANGES

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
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

        # Auto-order switch DB lifecycle: default OFF, refused without heartbeat,
        # Decimal expected check, updated_at preserved, auto_disabled_at preserved on
        # repeated OFF, order-settings edit keeps switch ON, key delete disarms.
        store = ExchangeKeyStore(app.state.settings.ai_store())
        store.save(
            "okx",
            "live",
            SavedExchangeKeys(
                keys={
                    "api_key": SecretStr("k-db-1"),
                    "secret_key": SecretStr("s-db-1"),
                    "passphrase": SecretStr("p-db-1"),
                },
                perm="read_only,trade",
                ip="198.51.100.10",
                label="db-test",
                uid="10001",
                saved_at=datetime.now(UTC),
            ),
        )
        db_redis_store: dict[str, str] = {}

        class _DbFakeRedisConn:
            async def get(self, key: str):
                return db_redis_store.get(key)

            async def delete(self, key: str):
                db_redis_store.pop(key, None)

        app.state.redis = SimpleNamespace(connection=lambda: _DbFakeRedisConn())

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            saved_before = (
                await pool.fetchrow(
                    "SELECT updated_at FROM exchange_order_settings "
                    "WHERE exchange = 'okx' AND env = 'live'"
                )
            )["updated_at"]

            # Without heartbeat -> 409 "下单程序没在运行"
            offline_res = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={
                    "enabled": True,
                    "confirm": True,
                    "expected": {"max_orders": 1, "order_usdt": 0.01, "leverage": 1},
                },
            )
            assert offline_res.status_code == 409
            assert "下单程序没在运行" in offline_res.json()["error"]["message"]

            # Fresh heartbeat allows ON only when expected matches (Decimal equality)
            db_redis_store[ORDERS_HEARTBEAT_REDIS_KEY] = json.dumps(
                {"ts": datetime.now(UTC).isoformat()}
            )
            mismatch_res = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={
                    "enabled": True,
                    "confirm": True,
                    "expected": {"max_orders": 1, "order_usdt": 0.02, "leverage": 1},
                },
            )
            assert mismatch_res.status_code == 409
            assert (
                "下单设置刚被改过，请重新确认"
                in mismatch_res.json()["error"]["message"]
            )

            on_res = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={
                    "enabled": True,
                    "confirm": True,
                    "expected": {"max_orders": 1, "order_usdt": 0.01, "leverage": 1},
                },
            )
            assert on_res.status_code == 200
            on_body = on_res.json()
            assert on_body["enabled"] is True
            assert isinstance(on_body["enabled_at"], str)

            # Enabling must NOT touch updated_at
            saved_after_on = (
                await pool.fetchrow(
                    "SELECT updated_at FROM exchange_order_settings "
                    "WHERE exchange = 'okx' AND env = 'live'"
                )
            )["updated_at"]
            assert saved_after_on == saved_before

            # Updating amount/leverage/count leaves auto_enabled=True untouched
            upd = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json={"max_orders": 4, "order_usdt": 120, "leverage": 3},
            )
            assert upd.status_code == 200
            saved_after_upd = (
                await pool.fetchrow(
                    "SELECT updated_at FROM exchange_order_settings "
                    "WHERE exchange = 'okx' AND env = 'live'"
                )
            )["updated_at"]
            listed = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert listed["okx"]["auto_order"]["live"]["enabled"] is True
            assert (
                listed["okx"]["auto_order"]["live"]["enabled_at"]
                == on_body["enabled_at"]
            )

            # Deleting key turns switch OFF with reason key_changed, keeps updated_at
            del_res = await client.delete(f"{EXCHANGES_URL}/okx/keys/live")
            assert del_res.status_code == 204
            after_del = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert after_del["okx"]["auto_order"]["live"]["enabled"] is False
            assert (
                after_del["okx"]["auto_order"]["live"]["disabled_reason"]
                == "key_changed"
            )
            row_after_del = await pool.fetchrow(
                "SELECT updated_at, auto_disabled_at FROM exchange_order_settings "
                "WHERE exchange = 'okx' AND env = 'live'"
            )
            assert row_after_del["updated_at"] == saved_after_upd
            disabled_at_1 = row_after_del["auto_disabled_at"]
            assert disabled_at_1 is not None

            # Turning OFF an already-off switch keeps auto_disabled_at & updated_at
            off_again = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": False},
            )
            assert off_again.status_code == 200
            row_after_off2 = await pool.fetchrow(
                "SELECT updated_at, auto_disabled_at, auto_disabled_reason "
                "FROM exchange_order_settings "
                "WHERE exchange = 'okx' AND env = 'live'"
            )
            assert row_after_off2["updated_at"] == saved_after_upd
            assert row_after_off2["auto_disabled_at"] == disabled_at_1
            assert row_after_off2["auto_disabled_reason"] == "key_changed"
    finally:
        await pool.execute("DELETE FROM exchange_order_settings")
        await pool.close()
        _clear_inprogress_collector()


def test_auto_order_migration_verbatim_in_init_db_and_ci():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_auto_order.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_auto_order.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert (
        "ADD COLUMN IF NOT EXISTS auto_enabled BOOLEAN NOT NULL DEFAULT FALSE"
        in migration
    )
    assert "ADD COLUMN IF NOT EXISTS auto_enabled_at TIMESTAMPTZ" in migration
    assert "ADD COLUMN IF NOT EXISTS auto_disabled_at TIMESTAMPTZ" in migration
    assert "ADD COLUMN IF NOT EXISTS auto_disabled_reason TEXT" in migration
    assert "DROP COLUMN IF EXISTS auto_enabled" in rollback
    assert "migrate_auto_order" in ci_backend


async def test_auto_order_switch_validation_409_rules_heartbeat_and_key_change(
    tmp_path, monkeypatch
):
    rows: dict[tuple[str, str], dict] = {}
    redis_store: dict[str, str] = {}

    class _FakeRedisConn:
        async def get(self, key: str):
            return redis_store.get(key)

        async def delete(self, key: str):
            redis_store.pop(key, None)

    class _FakeRedis:
        def connection(self):
            return _FakeRedisConn()

    class _FakeConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql, *args, **_kw):
            return True

        async def fetch(self, sql, *args, **_kw):
            if "FROM exchange_order_settings" in sql:
                return list(rows.values())
            if "FROM trade_bot_trades" in sql:
                if activity_state["fail"]:
                    raise OSError("trade_bot_trades unreadable")
                if "status IN ('skipped', 'failed')" in sql:
                    return list(activity_state["skips_and_fails"])
                return []
            return []

        async def fetchrow(self, sql, *args, **_kw):
            now = datetime.now(UTC)
            if "INSERT INTO exchange_order_settings" in sql:
                ex, env, max_o, usdt, lev = args
                prev = rows.get((ex, env), {})
                row = {
                    "exchange": ex,
                    "env": env,
                    "max_orders": max_o,
                    "order_usdt": usdt,
                    "leverage": lev,
                    "updated_at": now,
                    "auto_enabled": prev.get("auto_enabled", False),
                    "auto_enabled_at": prev.get("auto_enabled_at"),
                    "auto_disabled_at": prev.get("auto_disabled_at"),
                    "auto_disabled_reason": prev.get("auto_disabled_reason"),
                }
                rows[(ex, env)] = row
                return row
            if "WHERE exchange = $1 AND env = $2" in sql and "SELECT " in sql:
                return rows.get((args[0], args[1]))
            if "SET auto_enabled = TRUE" in sql:
                ex, env, exp_max, exp_usdt, exp_lev = args
                assert isinstance(exp_usdt, Decimal)
                row = rows.get((ex, env))
                if row is None:
                    return None
                if (
                    row["max_orders"] != exp_max
                    or Decimal(str(row["order_usdt"])) != exp_usdt
                    or row["leverage"] != exp_lev
                ):
                    return None
                if not row["auto_enabled"]:
                    row["auto_enabled_at"] = now
                row["auto_enabled"] = True
                row["auto_disabled_at"] = None
                row["auto_disabled_reason"] = None
                return row
            if "SET auto_enabled = FALSE" in sql:
                ex, env, reason = args
                row = rows.get((ex, env))
                if row is None:
                    return None
                if row["auto_enabled"]:
                    row["auto_disabled_reason"] = reason
                    row["auto_disabled_at"] = now
                row["auto_enabled"] = False
                return row
            return None

        async def execute(self, sql, *args, **_kw):
            if fail_db_execute["enabled"]:
                raise OSError("db connection lost")
            if "auto_disabled_reason = 'key_changed'" in sql:
                row = rows.get((args[0], args[1]))
                if row is not None and row["auto_enabled"]:
                    row["auto_enabled"] = False
                    row["auto_disabled_at"] = datetime.now(UTC)
                    row["auto_disabled_reason"] = "key_changed"
            return None

    fail_db_execute = {"enabled": False}
    activity_state: dict = {"fail": False, "skips_and_fails": []}

    @asynccontextmanager
    async def acquire(*, timeout=None):
        yield _FakeConn()

    app = _build_app(
        tmp_path, database=SimpleNamespace(pool=SimpleNamespace(acquire=acquire))
    )
    app.state.redis = _FakeRedis()
    store = ExchangeKeyStore(app.state.settings.ai_store())

    def _put_okx_key(perm: str) -> None:
        store.save(
            "okx",
            "live",
            SavedExchangeKeys(
                keys={
                    "api_key": SecretStr("k-fake-1"),
                    "secret_key": SecretStr("s-fake-1"),
                    "passphrase": SecretStr("p-fake-1"),
                },
                perm=perm,
                ip="198.51.100.1",
                label="test",
                uid="424242",
                saved_at=datetime.now(UTC),
            ),
        )

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            # 1) Initial GET: default OFF, OKX available, Binance unavailable
            init_res = await client.get(EXCHANGES_URL)
            assert init_res.status_code == 200
            by_id = {r["id"]: r for r in init_res.json()}
            assert by_id["okx"]["auto_order"]["live"] == {
                "enabled": False,
                "available": True,
                "unavailable_reason": None,
                "enabled_at": None,
                "disabled_reason": None,
                "service_ok": False,
                "last_seen": None,
                "activity_ok": True,
                "open_orders": [],
                "recent_skips": [],
            }
            assert by_id["binance"]["auto_order"]["live"]["available"] is False
            assert (
                by_id["binance"]["auto_order"]["live"]["unavailable_reason"]
                == "币安下单还没接上"
            )

            # 2) Binance ON -> 409 "币安下单还没接上"
            r_bn = await client.put(
                f"{EXCHANGES_URL}/binance/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_bn.status_code == 409
            assert "币安下单还没接上" in r_bn.json()["error"]["message"]

            # 3) OKX ON refused 409 for each missing prerequisite
            # 3a) no key
            r_nokey = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_nokey.status_code == 409

            # 3b) read-only key (no trade permission)
            _put_okx_key("read_only")
            r_ro = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_ro.status_code == 409
            assert "交易权限" in r_ro.json()["error"]["message"]

            # 3c) withdraw key
            _put_okx_key("read_only,trade,withdraw")
            r_wd = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_wd.status_code == 409
            assert "提现" in r_wd.json()["error"]["message"]

            # 3d) trade key, but no saved order settings
            _put_okx_key("read_only,trade")
            r_noset = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_noset.status_code == 409
            assert "下单设置" in r_noset.json()["error"]["message"]

            # 3e) order settings saved, but service heartbeat missing -> 409 offline
            r_set = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json={"max_orders": 3, "order_usdt": 100.5, "leverage": 4},
            )
            assert r_set.status_code == 200
            saved_updated_at = rows[("okx", "live")]["updated_at"]
            exp_ok = {"max_orders": 3, "order_usdt": 100.5, "leverage": 4}
            r_offline = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True, "expected": exp_ok},
            )
            assert r_offline.status_code == 409
            assert "下单程序没在运行" in r_offline.json()["error"]["message"]

            # 3f) Heartbeat > 5s in future or > 60s old -> service_ok=False, 409
            future_bad = (datetime.now(UTC) + timedelta(seconds=10)).isoformat()
            redis_store[ORDERS_HEARTBEAT_REDIS_KEY] = json.dumps({"ts": future_bad})
            g_fut = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert g_fut["okx"]["auto_order"]["live"]["service_ok"] is False
            r_fut = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True, "expected": exp_ok},
            )
            assert r_fut.status_code == 409
            assert "下单程序没在运行" in r_fut.json()["error"]["message"]

            stale_ts = (datetime.now(UTC) - timedelta(seconds=90)).isoformat()
            redis_store[ORDERS_HEARTBEAT_REDIS_KEY] = json.dumps({"ts": stale_ts})
            g_stale = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert g_stale["okx"]["auto_order"]["live"]["service_ok"] is False
            assert g_stale["okx"]["auto_order"]["live"]["last_seen"] is not None

            # Within +5s future clock skew is accepted
            future_ok = (datetime.now(UTC) + timedelta(seconds=3)).isoformat()
            redis_store[ORDERS_HEARTBEAT_REDIS_KEY] = json.dumps({"ts": future_ok})
            g_fut_ok = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert g_fut_ok["okx"]["auto_order"]["live"]["service_ok"] is True

            fresh_ts = (datetime.now(UTC) - timedelta(seconds=10)).isoformat()
            redis_store[ORDERS_HEARTBEAT_REDIS_KEY] = json.dumps({"ts": fresh_ts})

            # 3g) confirm=False -> 409; missing or stale expected -> 409
            r_noconf = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": False, "expected": exp_ok},
            )
            assert r_noconf.status_code == 409
            assert "确认" in r_noconf.json()["error"]["message"]

            r_noexp = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True},
            )
            assert r_noexp.status_code == 409
            assert "下单设置刚被改过，请重新确认" in r_noexp.json()["error"]["message"]

            r_stale_exp = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={
                    "enabled": True,
                    "confirm": True,
                    "expected": {"max_orders": 3, "order_usdt": 100.51, "leverage": 4},
                },
            )
            assert r_stale_exp.status_code == 409
            assert (
                "下单设置刚被改过，请重新确认" in r_stale_exp.json()["error"]["message"]
            )

            # 4) Strict bool validation -> 422
            r_bad = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": "true", "confirm": True, "expected": exp_ok},
            )
            assert r_bad.status_code == 422

            # 5) Valid ON -> 200, sets enabled_at, preserves updated_at
            r_on = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": True, "confirm": True, "expected": exp_ok},
            )
            assert r_on.status_code == 200
            assert r_on.headers["cache-control"] == "no-store"
            on_data = r_on.json()
            assert on_data["enabled"] is True
            assert on_data["enabled_at"] is not None
            assert on_data["service_ok"] is True
            assert rows[("okx", "live")]["updated_at"] == saved_updated_at

            # 6) Changing order settings keeps switch ON
            r_chg = await client.put(
                f"{EXCHANGES_URL}/okx/order-settings/live",
                json={"max_orders": 2, "order_usdt": 150, "leverage": 3},
            )
            assert r_chg.status_code == 200
            assert rows[("okx", "live")]["auto_enabled"] is True
            updated_after_chg = rows[("okx", "live")]["updated_at"]

            # 7) Failing DB during key save or delete -> 503 and key file untouched!
            class _StubClient:
                async def account_config(self):
                    return {
                        "uid": "424242",
                        "acct_lv": "2",
                        "pos_mode": "long_short_mode",
                        "perm": "read_only,trade",
                        "ip": "198.51.100.1",
                        "label": "new",
                    }

            monkeypatch.setitem(
                EXCHANGES,
                "okx",
                replace(EXCHANGES["okx"], factory=lambda _s, _k, _e: _StubClient()),
            )
            key_path = tmp_path / "exchange_okx_live.enc"
            key_bytes_before = key_path.read_bytes()

            fail_db_execute["enabled"] = True
            r_key_fail = await client.put(
                f"{EXCHANGES_URL}/okx/keys/live",
                json={
                    "api_key": "k-new-fail",
                    "secret_key": "s-new-fail",
                    "passphrase": "p-new-fail",
                },
            )
            assert r_key_fail.status_code == 503
            assert (
                "没能先关掉自动下单，密钥没有改动"
                in r_key_fail.json()["error"]["message"]
            )
            assert key_path.read_bytes() == key_bytes_before

            r_del_fail = await client.delete(f"{EXCHANGES_URL}/okx/keys/live")
            assert r_del_fail.status_code == 503
            assert (
                "没能先关掉自动下单，密钥没有改动"
                in r_del_fail.json()["error"]["message"]
            )
            assert key_path.read_bytes() == key_bytes_before
            fail_db_execute["enabled"] = False

            # Missing DB pool also refuses key change with 503 and leaves key intact
            saved_db = app.state.database
            app.state.database = SimpleNamespace(pool=None)
            r_nopool = await client.delete(f"{EXCHANGES_URL}/okx/keys/live")
            assert r_nopool.status_code == 503
            assert (
                "没能先关掉自动下单，密钥没有改动"
                in r_nopool.json()["error"]["message"]
            )
            assert key_path.read_bytes() == key_bytes_before
            app.state.database = saved_db

            # 8) Saving new key turns switch OFF with key_changed, keeps updated_at
            r_key = await client.put(
                f"{EXCHANGES_URL}/okx/keys/live",
                json={
                    "api_key": "k-new-1",
                    "secret_key": "s-new-1",
                    "passphrase": "p-new-1",
                },
            )
            assert r_key.status_code == 200
            assert rows[("okx", "live")]["auto_enabled"] is False
            assert rows[("okx", "live")]["auto_disabled_reason"] == "key_changed"
            assert rows[("okx", "live")]["updated_at"] == updated_after_chg

            # 9) Re-enable, then OFF even if key broken; repeat OFF keeps disabled_at
            r_on2 = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={
                    "enabled": True,
                    "confirm": True,
                    "expected": {"max_orders": 2, "order_usdt": 150, "leverage": 3},
                },
            )
            assert r_on2.status_code == 200
            store.delete("okx", "live")  # simulate missing/broken key
            r_off = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": False},
            )
            assert r_off.status_code == 200
            assert r_off.json()["enabled"] is False
            assert r_off.json()["disabled_reason"] == "user_stop"
            first_disabled_at = rows[("okx", "live")]["auto_disabled_at"]
            assert rows[("okx", "live")]["updated_at"] == updated_after_chg

            r_off_again = await client.put(
                f"{EXCHANGES_URL}/okx/auto-order/live",
                json={"enabled": False},
            )
            assert r_off_again.status_code == 200
            assert rows[("okx", "live")]["auto_disabled_at"] == first_disabled_at
            assert rows[("okx", "live")]["updated_at"] == updated_after_chg

            # 10) Failed activity read -> activity_ok=False (never hides as empty!)
            activity_state["fail"] = True
            g_act_fail = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            assert g_act_fail["okx"]["auto_order"]["live"]["activity_ok"] is False
            assert g_act_fail["okx"]["auto_order"]["live"]["open_orders"] == []
            assert g_act_fail["okx"]["auto_order"]["live"]["recent_skips"] == []
            activity_state["fail"] = False

            # 11) Failed orders included alongside skips in plain Chinese + OKX msg
            activity_state["skips_and_fails"] = [
                {
                    "id": 91,
                    "symbol": "SOL-USDT-SWAP",
                    "binance_symbol": "SOL-USDT-SWAP",
                    "status": "failed",
                    "skip_reason": None,
                    "error": "51008: Insufficient balance",
                    "created_at": datetime.now(UTC),
                },
                {
                    "id": 92,
                    "symbol": "DOGE-USDT-SWAP",
                    "binance_symbol": "DOGE-USDT-SWAP",
                    "status": "failed",
                    "skip_reason": None,
                    "error": "51000",
                    "created_at": datetime.now(UTC),
                },
                {
                    "id": 93,
                    "symbol": "PEPE-USDT-SWAP",
                    "binance_symbol": "1000PEPE-USDT-SWAP",
                    "status": "skipped",
                    "skip_reason": "slots_full",
                    "error": None,
                    "created_at": datetime.now(UTC),
                },
            ]
            g_act = {r["id"]: r for r in (await client.get(EXCHANGES_URL)).json()}
            okx_ao = g_act["okx"]["auto_order"]["live"]
            assert okx_ao["activity_ok"] is True
            assert [item["status"] for item in okx_ao["recent_skips"]] == [
                "failed",
                "failed",
                "skipped",
            ]
            assert (
                okx_ao["recent_skips"][0]["skip_reason_text"]
                == "下单失败：Insufficient balance"
            )
            assert (
                okx_ao["recent_skips"][1]["skip_reason_text"] == "下单失败（OKX 拒绝）"
            )
            assert okx_ao["recent_skips"][2]["skip_reason_text"] == "已满仓，未开新单"
    finally:
        _clear_inprogress_collector()

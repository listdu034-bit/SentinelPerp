"""Manual order safety with encrypted fixture credentials and mock OKX requests."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import asyncpg
import httpx
import pytest

from backend.config.key_store import KeyStore
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_client import LIVE_WRITE_ENDPOINTS, WRITE_ENDPOINTS, OkxClient
from backend.exchange.okx_keys import OkxKeys
from backend.trading import manual
from backend.trading.manual_models import (
    Amend,
    AmendTPSL,
    Cancel,
    CancelTPSL,
    Close,
    ManualSettings,
    Place,
)
from backend.trading.manual_orders import ManualRejected

SYMBOL = "SOL-USDT-SWAP"
KEYS = {
    "api_key": "manual-fixture-api",
    "secret_key": "manual-fixture-secret",
    "passphrase": "manual-fixture-passphrase",
}
BASE = "https://okx.invalid"
TRADE = "/api/v5/trade/"
PLACE = {
    "action": "place",
    "symbol": SYMBOL,
    "side": "long",
    "type": "market",
    "notional_usdt": "11.85",
    "leverage": 1,
    "sl_px": "95.04",
    "tp_px": "110.04",
}
POSITION = {
    "instId": SYMBOL,
    "posSide": "long",
    "pos": "1",
    "notionalUsd": "10",
    "mgnMode": "isolated",
    "posId": "72",
    "lever": "1",
}
ENTRY = {
    "instId": SYMBOL,
    "ordId": "43",
    "side": "buy",
    "posSide": "long",
    "ordType": "limit",
    "tdMode": "isolated",
    "sz": "1",
    "lever": "1",
    "accFillSz": "0",
    "px": "98",
    "reduceOnly": "false",
    "attachAlgoOrds": [{"slTriggerPx": "95", "tpTriggerPx": "110"}],
}


class Exchange:
    def __init__(self):
        self.posts = []
        self.reads = []
        self.uid = "456"
        self.permissions = "read_only,trade"
        self.positions = []
        self.orders = []
        self.algos = []
        self.history = []
        self.fail_path = None
        self.reject = False
        self.last = "100"
        self.mode = "long_short_mode"
        self.ambiguous = None
        self.block_path = None
        self.blocked = asyncio.Event()
        self.release = asyncio.Event()

    async def respond(self, request):
        path = request.url.path
        params = request.url.params
        if path == self.block_path:
            self.block_path = None
            self.blocked.set()
            await self.release.wait()
        if request.method == "POST":
            self.posts.append((path, json.loads(request.content)))
            if path == self.fail_path:
                raise httpx.ReadTimeout(KEYS["api_key"], request=request)
            if self.ambiguous and path == TRADE + "order":
                status, payload = self.ambiguous
                return httpx.Response(status, json=payload)
            if self.reject and path == TRADE + "order":
                secrets = " ".join((*KEYS.values(), request.headers["OK-ACCESS-SIGN"]))
                return httpx.Response(
                    200,
                    json={
                        "code": "1",
                        "data": [{"sCode": "51008", "sMsg": "余额不足 " + secrets}],
                    },
                )
            return httpx.Response(
                200, json={"code": "0", "data": [{"ordId": "80", "sCode": "0"}]}
            )
        self.reads.append((path, params))
        if path == self.fail_path and path != TRADE + "order":
            raise httpx.ReadTimeout(KEYS["api_key"], request=request)
        data = {
            "/api/v5/account/config": [
                {
                    "uid": self.uid,
                    "acctLv": "2",
                    "posMode": self.mode,
                    "perm": self.permissions,
                    "ip": "203.0.113.1",
                },
            ],
            "/api/v5/account/positions": self.positions,
            "/api/v5/account/positions-history": self.history,
            "/api/v5/account/balance": [
                {"details": [{"ccy": "USDT", "availBal": "500"}]}
            ],
            "/api/v5/account/instruments": [
                {
                    "instId": SYMBOL,
                    "state": "live",
                    "ctType": "linear",
                    "settleCcy": "USDT",
                    "tickSz": "0.1",
                    "lotSz": "0.01",
                    "minSz": "0.01",
                    "ctVal": "0.1",
                    "lever": "5",
                }
            ],
            "/api/v5/market/ticker": [{"last": self.last}],
            TRADE + "orders-pending": self.orders,
            TRADE + "orders-algo-pending": self.algos
            if params.get("ordType") == "oco"
            else [],
            TRADE + "order": [],
            TRADE + "order-algo": [],
        }[path]
        return httpx.Response(200, json={"code": "0", "data": data})


class MemoryDB:
    def __init__(self):
        self.settings = {}
        self.rows = {}
        self.bot_active = False
        self.locks = {}
        self.lock_timeout = False
        self.stop_committed = asyncio.Event()

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, sql, *args, **kwargs):
        if "pg_advisory_lock" in sql:
            if self.lock_timeout:
                raise TimeoutError
            await self.locks.setdefault(args[0], asyncio.Lock()).acquire()
            return
        if "pg_advisory_unlock" in sql:
            self.locks[args[0]].release()
            return
        if "status = 'sending'" in sql:
            self.rows[args[0]].update(status="sending", sent_at=datetime.now(UTC))
            return "UPDATE 1"
        elif "INSERT INTO manual_trade_settings" in sql:
            row = self.settings.setdefault(args[0], ManualSettings().model_dump())
            row["enabled"] = False
            row["stop_generation"] = row.get("stop_generation", 0) + 1
            self.stop_committed.set()
        else:
            pytest.fail(f"Unexpected execute: {sql}")

    async def fetchrow(self, sql, *args):
        if "SELECT * FROM manual_trade_settings" in sql:
            return self.settings.get(args[0])
        if "SELECT enabled, stop_generation" in sql:
            return self.settings.get(args[0])
        if "INSERT INTO manual_trade_settings" in sql:
            generation = self.settings.get(args[0], {}).get("stop_generation", 0)
            if args[1] and args[-1] != generation:
                return None
            self.settings[args[0]] = {
                **dict(zip(ManualSettings.model_fields, args[1:-1])),
                "stop_generation": generation,
            }
            return self.settings[args[0]]
        if "INSERT INTO manual_trade_actions" in sql:
            row = dict(
                zip(
                    (
                        "id",
                        "env",
                        "account_uid",
                        "action",
                        "symbol",
                        "request",
                        "cl_ord_id",
                        "ord_id",
                        "expires_at",
                    ),
                    args,
                ),
                status="preview",
                error=None,
                sent_at=None,
            )
            self.rows[args[0]] = row
            return row.copy()
        if "SELECT * FROM manual_trade_actions" in sql:
            row = self.rows.get(args[0])
            return row.copy() if row and row["env"] == args[1] else None
        if "UPDATE manual_trade_actions" in sql:
            row = self.rows[args[0]]
            row.update(status=args[1], ord_id=args[2] or row["ord_id"], error=args[3])
            return row.copy()
        pytest.fail(f"Unexpected fetchrow: {sql}")

    async def fetch(self, sql, *args):
        assert "FROM manual_trade_actions" in sql
        return [
            {
                key: row[key]
                for key in ("id", "action", "symbol", "ord_id", "status", "error")
            }
            for row in self.rows.values()
            if row["env"] == args[0]
        ][: args[1]]

    async def fetchval(self, sql, *args):
        if "trade_bot_trades" in sql:
            return self.bot_active
        if "SELECT count(*)" in sql:
            return sum(
                row["env"] == args[0] and row["sent_at"] is not None
                for row in self.rows.values()
            )
        pytest.fail(f"Unexpected fetchval: {sql}")


@pytest.fixture
def manual_setup(tmp_path, monkeypatch):
    settings = type(
        "Settings",
        (),
        {"okx_rest_url": BASE, "ai_store": lambda self: KeyStore(tmp_path)},
    )()
    store = ExchangeKeyStore(settings.ai_store())
    saved = SavedExchangeKeys(
        keys=KEYS,
        perm="read_only,trade",
        ip="203.0.113.1",
        uid="456",
        saved_at=datetime.now(UTC),
    )
    store.save("okx", "live", saved)
    remote = Exchange()
    invalidations = []

    class MockClient(OkxClient):
        def __init__(self, *args, **kwargs):
            super().__init__(
                *args, **kwargs, transport=httpx.MockTransport(remote.respond)
            )
            self.live_write = kwargs.get("allow_live_writes") is True

        async def _request(self, method, path, body=""):
            if self.live_write:
                assert method == "POST"
            return await super()._request(method, path, body)

    monkeypatch.setattr(manual, "OkxClient", MockClient)

    async def invalidate():
        invalidations.append(True)

    def service(db, env="live"):
        return manual.ManualTrading(db, settings, env, invalidate)

    return service, remote, invalidations


async def test_allowlists_fail_closed_for_unrelated_write_paths():
    expected = WRITE_ENDPOINTS | {
        TRADE + path
        for path in ("amend-order", "cancel-order", "amend-algos", "cancel-algos")
    }
    assert LIVE_WRITE_ENDPOINTS == expected
    seen = []

    def respond(request):
        seen.append(request.url.path)
        assert request.method == "POST"
        assert "x-simulated-trading" not in request.headers
        return httpx.Response(200, json={"code": "0", "data": []})

    transport = httpx.MockTransport(respond)
    live = OkxClient(
        BASE, OkxKeys(**KEYS), "live", transport=transport, allow_live_writes=True
    )
    for path in (
        *expected,
        "/api/v5/asset/withdrawal",
        "/api/v5/asset/transfer",
        "/api/v5/users/subaccount/modify-apikey",
    ):
        if path in expected:
            await live._post(path, {})
        else:
            with pytest.raises(ValueError):
                await live._post(path, {})
    with pytest.raises(ValueError):
        await live._request("DELETE", TRADE + "order")
    assert set(seen) == expected


async def test_live_preview_is_exact_single_use_and_durable_before_post(
    manual_setup, monkeypatch
):
    factory, remote, invalidations = manual_setup
    db = MemoryDB()
    service = factory(db)
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    assert remote.posts == []
    row = db.rows[preview["id"]]
    plan = json.loads(row["request"])
    expected = plan["writes"]
    order = expected[-1][1]
    assert order["sz"] == "1.18"
    assert order["attachAlgoOrds"][0]["slTriggerPx"] == "95"
    assert order["attachAlgoOrds"][0]["tpTriggerPx"] == "110.1"
    assert order["clOrdId"] == preview["id"].hex
    real_request = manual.OkxClient._request

    async def inspect_intent(client, method, path, body=""):
        if method == "POST":
            assert db.rows[preview["id"]]["status"] == "sending"
            assert db.rows[preview["id"]]["sent_at"] is not None
        return await real_request(client, method, path, body)

    monkeypatch.setattr(manual.OkxClient, "_request", inspect_intent)
    remote.last = "100.01"
    with pytest.raises(ValueError, match="Invalid OKX environment"):
        factory(db, "demo")
    restart = factory(db)
    first = await restart.confirm(preview["id"])
    assert first == {"status": "ok", "ord_id": "80", "error": None}
    assert await restart.confirm(preview["id"]) == first
    assert [list(write) for write in remote.posts] == expected
    assert invalidations == [True]


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ("expired", "expired"),
        ("disabled", "rejected"),
        ("notional", "rejected"),
        ("positions", "rejected"),
        ("loss", "rejected"),
        ("uid", "rejected"),
        ("rate", "rejected"),
    ],
)
async def test_confirm_rechecks_account_time_arming_and_limits(
    manual_setup, change, status
):
    factory, remote, _ = manual_setup
    db = MemoryDB()
    service = factory(db)
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    if change == "expired":
        db.rows[preview["id"]]["expires_at"] -= timedelta(minutes=2)
    elif change == "disabled":
        db.settings["live"]["enabled"] = False
    elif change == "notional":
        db.settings["live"]["max_notional_usdt"] = 5
    elif change == "positions":
        remote.positions = [
            {**POSITION, "instId": "ETH-USDT-SWAP"},
            {**POSITION, "instId": "XRP-USDT-SWAP"},
        ]
    elif change == "loss":
        remote.history = [
            {
                "instId": SYMBOL,
                "uTime": str(int(datetime.now(UTC).timestamp() * 1000)),
                "realizedPnl": "-10",
            }
        ]
    elif change == "uid":
        remote.uid = "457"
    elif change == "rate":
        for _ in range(10):
            db.rows[uuid4()] = {"env": "live", "sent_at": datetime.now(UTC)}
    assert (await service.confirm(preview["id"]))["status"] == status
    assert remote.posts == []


@pytest.mark.parametrize(
    "failure",
    [
        "/api/v5/account/balance",
        "/api/v5/account/positions",
        TRADE + "orders-pending",
        "/api/v5/account/instruments",
        "/api/v5/account/positions-history",
    ],
)
async def test_open_fails_closed_when_risk_inputs_unavailable(manual_setup, failure):
    factory, remote, _ = manual_setup
    service = factory(MemoryDB())
    await service.save_settings(ManualSettings(enabled=True))
    remote.fail_path = failure
    with pytest.raises(manual.OkxUnavailable):
        await service.preview(Place(**PLACE))
    assert remote.posts == []


@pytest.mark.parametrize("action", ["place", "amend", "cancel"])
async def test_unknown_action_rereads_and_never_resends(manual_setup, action):
    factory, remote, invalidations = manual_setup
    service = factory(MemoryDB())
    await service.save_settings(ManualSettings(enabled=True, max_notional_usdt=30))
    remote.orders = [ENTRY]
    payloads = {
        "place": Place(**PLACE),
        "amend": Amend(action="amend", ord_id="43", new_px="99"),
        "cancel": Cancel(action="cancel", ord_id="43"),
    }
    preview = await service.preview(payloads[action])
    path = (
        TRADE
        + {"place": "order", "amend": "amend-order", "cancel": "cancel-order"}[action]
    )
    remote.fail_path = path
    first = await service.confirm(preview["id"])
    assert first["status"] == "unknown"
    assert "请在 OKX 核对" in first["error"]
    assert await service.confirm(preview["id"]) == first
    assert sum(endpoint == path for endpoint, _ in remote.posts) == 1
    lookup = next(
        params for endpoint, params in remote.reads if endpoint == TRADE + "order"
    )
    assert (
        lookup.get("clOrdId") == preview["id"].hex
        if action == "place"
        else lookup.get("ordId") == "43"
    )
    assert len(invalidations) == 1


async def test_cancel_close_and_stop_work_disarmed_and_preserve_exits(manual_setup):
    factory, remote, _ = manual_setup
    service = factory(MemoryDB())
    remote.orders = [ENTRY, {**ENTRY, "ordId": "44", "side": "sell"}]
    remote.positions = [POSITION]
    remote.algos = [
        {
            "algoId": "88",
            "instId": SYMBOL,
            "side": "sell",
            "posSide": "long",
            "tdMode": "isolated",
            "slTriggerPx": "90",
            "tpTriggerPx": "110",
        }
    ]
    remote.fail_path = "/api/v5/account/balance"
    with pytest.raises(ManualRejected, match="不能移除或放宽止损"):
        await service.preview(CancelTPSL(action="cancel_tpsl", algo_id="88"))
    with pytest.raises(ManualRejected, match="仅适用于开仓挂单"):
        await service.preview(Cancel(action="cancel", ord_id="44"))
    for action in (
        Cancel(action="cancel", ord_id="43"),
        Close(action="close", symbol=SYMBOL, side="long"),
    ):
        preview = await service.preview(action)
        assert (await service.confirm(preview["id"]))["status"] == "ok"
    assert await service.stop() == {"enabled": False, "cancelled": ["43"], "failed": []}
    assert remote.posts[-1] == (
        TRADE + "cancel-order",
        {"instId": SYMBOL, "ordId": "43"},
    )
    assert [path for path, _ in remote.posts] == [
        TRADE + "cancel-order",
        TRADE + "close-position",
        TRADE + "cancel-order",
    ]


async def test_live_manual_blocks_collision_with_live_auto_bot(manual_setup):
    factory, remote, _ = manual_setup
    db = MemoryDB()
    db.bot_active = True
    live = factory(db)
    await live.save_settings(ManualSettings(enabled=True))
    with pytest.raises(ManualRejected, match="实盘自动交易正在使用此合约"):
        await live.preview(Place(**PLACE))
    db.bot_active = False
    assert await live.preview(Place(**PLACE))
    assert not remote.posts


async def test_rejection_never_persists_credentials(manual_setup, caplog):
    factory, remote, _ = manual_setup
    db = MemoryDB()
    service = factory(db)
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    remote.reject = True
    output = await service.confirm(preview["id"])
    assert output["status"] == "rejected"
    assert output["error"] == "51008 · 余额不足 •••• •••• •••• ••••"
    for secret in KEYS.values():
        assert all(
            secret not in text for text in (str(output), str(db.rows), caplog.text)
        )


async def test_postgres_restart_and_concurrent_confirm(manual_setup):
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires a dedicated PostgreSQL test database")
    factory, remote, _ = manual_setup
    schema = "manual_" + uuid4().hex
    owner = await asyncpg.connect(dsn)
    first = second = None
    try:
        await owner.execute(f'CREATE SCHEMA "{schema}"')
        await owner.execute(f'SET search_path TO "{schema}"')
        scripts = Path(__file__).resolve().parents[1] / "scripts"
        await owner.execute((scripts / "migrate_trade_bot.sql").read_text())
        await owner.execute((scripts / "migrate_manual_trade.sql").read_text())
        service = factory(owner)
        await service.save_settings(ManualSettings(enabled=True))
        preview = await service.preview(Place(**PLACE))
        assert not remote.posts
        await owner.close()
        config = {"search_path": schema}
        first = await asyncpg.connect(dsn, server_settings=config)
        second = await asyncpg.connect(dsn, server_settings=config)
        results = await asyncio.gather(
            factory(first).confirm(preview["id"]),
            factory(second).confirm(preview["id"]),
        )
        assert results == [{"status": "ok", "ord_id": "80", "error": None}] * 2
        assert sum(path == TRADE + "order" for path, _ in remote.posts) == 1
        assert await first.fetchval("SELECT count(*) FROM manual_trade_settings") == 1
        assert await first.fetchval("SELECT status FROM manual_trade_actions") == "ok"
        await first.execute((scripts / "rollback_manual_trade.sql").read_text())
        assert (
            await first.fetchval("SELECT to_regclass('manual_trade_actions')") is None
        )
    finally:
        for connection in (first, second):
            if connection is not None:
                await connection.close()
        if owner.is_closed():
            owner = await asyncpg.connect(dsn)
        await owner.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await owner.close()


def test_manual_http_validation_auth_and_operations(manual_setup):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.api.auth import current_user
    from backend.api.dependencies import get_db
    from backend.api.routes.exchange import router

    factory, remote, _ = manual_setup
    db = MemoryDB()
    settings = factory(db).settings
    app = FastAPI()
    app.state.settings = settings
    app.dependency_overrides[get_db] = lambda: db
    app.include_router(router, prefix="/api")
    api = TestClient(app)
    root = "/api/exchanges/okx/manual"
    live = {"env": "live"}
    assert api.get(root + "/settings", params=live).status_code == 401
    app.dependency_overrides[current_user] = lambda: {"sub": "fixture"}
    assert api.get(root + "/settings", params={"env": "demo"}).status_code == 422
    assert api.get(root + "/settings", params={"env": "other"}).status_code == 422
    assert api.get(root + "/settings").json()["enabled"] is False
    assert api.get(root + "/settings", params=live).json()["enabled"] is False
    assert (
        api.get(root + "/contract", params={**live, "symbol": "BTC"}).status_code == 422
    )
    assert api.get(root + "/contract", params={**live, "symbol": SYMBOL}).json()[
        "tradable"
    ]
    assert (
        api.post(root + "/confirm", params=live, json={"id": str(uuid4())}).status_code
        == 404
    )
    assert (
        api.put(root + "/settings", params=live, json={"enabled": True}).status_code
        == 200
    )
    invalid = api.post(
        root + "/preview",
        params=live,
        json={key: value for key, value in PLACE.items() if key != "sl_px"},
    )
    assert invalid.status_code == 422
    assert remote.posts == []
    preview = api.post(root + "/preview", params=live, json=PLACE)
    assert preview.status_code == 200, preview.text
    intent = {"id": preview.json()["id"]}
    assert (
        api.post(
            root + "/confirm", params=live, json={**intent, "size": 100}
        ).status_code
        == 422
    )
    assert (
        api.post(root + "/confirm", params={"env": "demo"}, json=intent).status_code
        == 422
    )
    response = api.post(root + "/confirm", params=live, json=intent)
    assert response.json() == {"status": "ok", "ord_id": "80", "error": None}
    assert (
        api.post(root + "/confirm", params=live, json=intent).json() == response.json()
    )
    assert [path for path, _ in remote.posts].count(TRADE + "order") == 1
    audit = api.get(root + "/actions", params=live)
    assert audit.json()[0]["status"] == "ok"
    assert "request" not in audit.json()[0]
    assert api.get(root + "/tpsl", params=live).json() == []
    assert api.post(root + "/stop", params=live).json()["enabled"] is False
    remote.permissions = "read_only"
    rejected = api.put(root + "/settings", params=live, json={"enabled": True})
    assert rejected.status_code == 400
    assert "交易权限" in rejected.json()["detail"]
    db.lock_timeout = True
    busy = api.post(root + "/confirm", params=live, json=intent)
    message = "上一笔操作还在处理，请稍后查看记录"
    assert busy.status_code == 409
    assert busy.json() == {"detail": message}
    assert api.post(root + "/preview", params=live, json=PLACE).status_code == 409
    db.settings["live"]["enabled"] = True
    assert api.post(root + "/stop", params=live).status_code == 409
    assert db.settings["live"]["enabled"] is False


@pytest.mark.parametrize(
    "error",
    [
        (400, {"code": "50004", "msg": "Endpoint request timeout", "data": []}),
        (200, {"code": "0", "data": [{"sCode": "50013", "sMsg": "System busy"}]}),
        (400, {"code": "50001", "msg": "Unavailable", "data": []}),
        (400, {"code": "50026", "msg": "System error", "data": []}),
    ],
)
async def test_ambiguous_okx_codes_are_reconciled_without_resend(manual_setup, error):
    factory, remote, _ = manual_setup
    service = factory(MemoryDB())
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    remote.ambiguous = error
    first = await service.confirm(preview["id"])
    assert first["status"] == "unknown"
    assert await service.confirm(preview["id"]) == first
    assert [path for path, _ in remote.posts].count(TRADE + "order") == 1
    assert any(
        path == TRADE + "order" and params.get("clOrdId") == preview["id"].hex
        for path, params in remote.reads
    )


async def test_leverage_timeout_reports_order_never_sent(manual_setup):
    factory, remote, _ = manual_setup
    service = factory(MemoryDB())
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    remote.fail_path = "/api/v5/account/set-leverage"
    result = await service.confirm(preview["id"])
    assert result == {
        "status": "rejected",
        "ord_id": None,
        "error": "杠杆设置未确认，订单没有发出",
    }
    assert await service.confirm(preview["id"]) == result
    assert [path for path, _ in remote.posts] == [remote.fail_path]
    assert not any(path == TRADE + "order" for path, _ in remote.reads)


@pytest.mark.parametrize(
    "blocked_path", ["/api/v5/account/balance", "/api/v5/account/set-leverage"]
)
async def test_stop_disarms_while_confirm_is_blocked(manual_setup, blocked_path):
    factory, remote, _ = manual_setup
    db = MemoryDB()
    service = factory(db)
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(Place(**PLACE))
    remote.block_path = blocked_path
    confirm = asyncio.create_task(service.confirm(preview["id"]))
    await asyncio.wait_for(remote.blocked.wait(), timeout=2)
    stop = asyncio.create_task(factory(db).stop())
    await asyncio.wait_for(db.stop_committed.wait(), timeout=2)
    assert not (await service.read_settings()).enabled
    assert not stop.done()
    remote.release.set()
    assert (await confirm)["status"] == "rejected"
    assert (await stop)["enabled"] is False
    assert not any(path == TRADE + "order" for path, _ in remote.posts)


async def test_stop_wins_over_an_older_settings_save(manual_setup):
    factory, remote, _ = manual_setup
    db = MemoryDB()
    service = factory(db)
    remote.block_path = "/api/v5/account/config"
    arm = asyncio.create_task(service.save_settings(ManualSettings(enabled=True)))
    await asyncio.wait_for(remote.blocked.wait(), timeout=2)
    stop = asyncio.create_task(factory(db).stop())
    await asyncio.wait_for(db.stop_committed.wait(), timeout=2)
    remote.release.set()
    with pytest.raises(ManualRejected, match="请重新确认开启"):
        await arm
    assert not (await stop)["enabled"]
    assert not (await service.read_settings()).enabled


async def test_tpsl_wire_shapes_and_stop_widening_guard(manual_setup):
    factory, remote, _ = manual_setup
    service = factory(MemoryDB())
    remote.positions = [POSITION]
    remote.algos = [
        {
            "algoId": "88",
            "instId": SYMBOL,
            "side": "sell",
            "posSide": "long",
            "tdMode": "isolated",
            "slTriggerPx": "90",
            "tpTriggerPx": "110",
            "sz": "1",
        }
    ]
    with pytest.raises(ManualRejected, match="不能移除或放宽止损"):
        await service.preview(AmendTPSL(action="amend_tpsl", algo_id="88", sl_px="89"))
    tighten = await service.preview(
        AmendTPSL(action="amend_tpsl", algo_id="88", sl_px="95.09", tp_px="111.03")
    )
    assert (await service.confirm(tighten["id"]))["status"] == "ok"
    await service.save_settings(ManualSettings(enabled=True))
    cancel = await service.preview(CancelTPSL(action="cancel_tpsl", algo_id="88"))
    assert (await service.confirm(cancel["id"]))["status"] == "ok"
    assert remote.posts == [
        (
            TRADE + "amend-algos",
            {
                "instId": SYMBOL,
                "algoId": "88",
                "newSlTriggerPx": "95",
                "newSlOrdPx": "-1",
                "newSlTriggerPxType": "last",
                "newTpTriggerPx": "111.1",
                "newTpOrdPx": "-1",
                "newTpTriggerPxType": "last",
                "cxlOnFail": False,
            },
        ),
        (TRADE + "cancel-algos", [{"instId": SYMBOL, "algoId": "88"}]),
    ]


async def test_short_order_rounds_stop_up_in_net_mode(manual_setup):
    factory, remote, _ = manual_setup
    remote.mode = "net_mode"
    service = factory(MemoryDB())
    await service.save_settings(ManualSettings(enabled=True))
    preview = await service.preview(
        Place(
            **{
                **PLACE,
                "side": "short",
                "sl_px": "105.01",
                "tp_px": "90.09",
            }
        )
    )
    assert (await service.confirm(preview["id"]))["status"] == "ok"
    leverage, order = (body for _, body in remote.posts)
    assert "posSide" not in order and "posSide" not in leverage
    assert order["side"] == "sell"
    assert order["reduceOnly"] is False
    assert order["attachAlgoOrds"][0]["slTriggerPx"] == "105.1"
    assert order["attachAlgoOrds"][0]["tpTriggerPx"] == "90"

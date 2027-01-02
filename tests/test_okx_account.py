"""OKX account tests with temporary encrypted storage and mock HTTP only."""

import base64
import hmac
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from pydantic import ValidationError

from backend.api.auth import current_user
from backend.api.main import create_app
from backend.api.routes import exchange
from backend.config.key_store import AIConfig, KeyStore
from backend.config.settings import Settings
from backend.exchange import okx_client
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_adapter import OkxAdapter
from backend.exchange.okx_client import OkxClient
from backend.exchange.okx_keys import OkxKeys
from backend.exchange.registry import EXCHANGES

EXCHANGES_URL = "/api/exchanges"
ROOT = f"{EXCHANGES_URL}/okx"
KEYS = {
    "api_key": "fixture-api-key-1234",
    "secret_key": "fixture-signing-secret",
    "passphrase": "fixture-passphrase",
}
NOW = datetime(2026, 12, 10, 8, 0, 0, 123000, tzinfo=UTC)
CONFIG = "/api/v5/account/config"
BALANCE = "/api/v5/account/balance"
POSITIONS = "/api/v5/account/positions"
ORDERS = "/api/v5/trade/orders-pending"
FILLS = "/api/v5/trade/fills-history"


class FixedClock:
    @staticmethod
    def now(tz):
        return NOW.astimezone(tz)


async def test_signing(monkeypatch, caplog):
    monkeypatch.setattr(okx_client, "datetime", FixedClock)
    caplog.set_level(logging.INFO, logger="httpx")

    def respond(request):
        assert request.method == "GET"
        assert request.url.raw_path == b"/api/v5/account/positions?instType=SWAP"
        assert request.headers["OK-ACCESS-KEY"] == KEYS["api_key"]
        assert request.headers["OK-ACCESS-PASSPHRASE"] == KEYS["passphrase"]
        assert request.headers["OK-ACCESS-TIMESTAMP"] == "2026-12-10T08:00:00.123Z"
        assert request.headers["OK-ACCESS-SIGN"] == (
            "0JMd36Z/zbpSLzBDX8roXaXnAkp9dPFwxnwNBVB4AeA="
        )
        assert "x-simulated-trading" not in request.headers
        return httpx.Response(200, json={"code": "0", "data": []})

    client = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
    )
    assert await client.positions() == []
    assert "instType" not in caplog.text
    with pytest.raises(ValueError, match="Invalid OKX environment"):
        OkxClient(
            "https://okx.invalid",
            OkxKeys(**KEYS),
            "demo",
            transport=httpx.MockTransport(respond),
        )


async def test_write_allowlist_and_live_refusal():
    assert okx_client.WRITE_ENDPOINTS == {
        "/api/v5/account/set-leverage",
        "/api/v5/trade/order",
        "/api/v5/trade/close-position",
    }

    requests = []

    def unexpected(request):
        requests.append(request)
        pytest.fail(f"Unexpected OKX request: {request.url.path}")

    transport = httpx.MockTransport(unexpected)
    live = OkxClient(
        "https://okx.invalid", OkxKeys(**KEYS), "live", transport=transport
    )
    symbol = "BTC-USDT-SWAP"
    for method, args in (
        (live.set_leverage, (symbol,)),
        (
            live.place_order,
            (symbol, "buy", None, Decimal(1), "fake", Decimal(2), Decimal(1)),
        ),
        (live.close_position, (symbol,)),
    ):
        with pytest.raises(ValueError, match="restricted to approved endpoints"):
            await method(*args)
    assert requests == []
    for path in okx_client.WRITE_ENDPOINTS:
        with pytest.raises(ValueError):
            await live._post(path, {})
    live_rw = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=transport,
        allow_live_writes=True,
    )
    with pytest.raises(ValueError):
        await live_rw._post("/api/v5/asset/withdrawal", {})


@pytest.mark.parametrize("pos_side", [None, "long"])
@pytest.mark.parametrize("code", ["0", "1"])
async def test_post_signature_exact_order_and_safe_rejection(
    pos_side, code, monkeypatch, caplog
):
    monkeypatch.setattr(okx_client, "datetime", FixedClock)
    caplog.set_level(logging.DEBUG)

    def respond(request):
        assert request.method == "POST"
        assert request.url.path == "/api/v5/trade/order"
        assert "x-simulated-trading" not in request.headers
        payload = {
            "instId": "BTC-USDT-SWAP",
            "tdMode": "isolated",
            "side": "buy",
            "ordType": "market",
            "sz": "2",
            "clOrdId": "spfake",
            "attachAlgoOrds": [
                {
                    "tpTriggerPx": "110",
                    "slTriggerPx": "95",
                    "tpOrdPx": "-1",
                    "slOrdPx": "-1",
                    "tpTriggerPxType": "last",
                    "slTriggerPxType": "last",
                }
            ],
        }
        if pos_side:
            payload["posSide"] = pos_side
        assert json.loads(request.content) == payload
        assert (
            request.content
            == json.dumps(json.loads(request.content), separators=(",", ":")).encode()
        )
        prehash = b"2026-12-10T08:00:00.123ZPOST/api/v5/trade/order" + request.content
        signature = base64.b64encode(
            hmac.digest(KEYS["secret_key"].encode(), prehash, "sha256")
        ).decode()
        assert request.headers["OK-ACCESS-SIGN"] == signature
        return httpx.Response(
            200,
            json={
                "code": code,
                "msg": "All operations failed" if code == "1" else "",
                "data": [
                    {
                        "sCode": "51008",
                        "sMsg": "Insufficient balance "
                        + " ".join((*KEYS.values(), signature)),
                    }
                ],
            },
        )

    client = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
        allow_live_writes=True,
    )
    with pytest.raises(
        okx_client.OkxError, match="Insufficient balance •••• •••• •••• ••••"
    ) as exc:
        await client.place_order(
            "BTC-USDT-SWAP",
            "buy",
            pos_side,
            Decimal("2.000000"),
            "spfake",
            Decimal("110.000000"),
            Decimal("95.000000"),
        )
    assert exc.value.code == "51008"
    assert not any(secret in caplog.text for secret in KEYS.values())
    assert "/api/v5/trade/order" not in caplog.text


async def test_order_formats_small_ticks_and_exponent_form_size():
    def respond(request):
        payload = json.loads(request.content)
        assert payload["sz"] == "100"
        (bracket,) = payload["attachAlgoOrds"]
        assert bracket["tpTriggerPx"] == "0.0014"
        assert bracket["slTriggerPx"] == "0.0001"
        return httpx.Response(200, json={"code": "0", "data": [{"sCode": "0"}]})

    client = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
        allow_live_writes=True,
    )
    await client.place_order(
        "AAA-USDT-SWAP",
        "buy",
        None,
        Decimal("1E+2"),
        "spfake",
        Decimal("0.00140000"),
        Decimal("0.00010000"),
    )


def test_key_store_shares_ai_cipher(tmp_path):
    ai = KeyStore(tmp_path)
    ai_config = AIConfig(api_key="fixture-ai-key", model="test-model")
    ai.save(ai_config)
    store = ExchangeKeyStore(ai)
    record = SavedExchangeKeys(
        keys={key: f" {value} " for key, value in KEYS.items()},
        perm="read,trade",
        uid="987654321",
        ip="203.0.113.1",
        saved_at=NOW,
    )
    store.save("okx", "demo", record)
    store.save("bybit", "demo", record)
    store.save("okx", "live", record)
    path = tmp_path / "exchange_okx_demo.enc"
    assert path.stat().st_mode & 0o777 == 0o600
    assert store.load("okx", "demo") == record
    assert store.load("okx", "live") == record
    assert store.load("bybit", "demo") == record
    assert store.load("bitget", "demo") is None
    assert ai.load() == ai_config
    encrypted = path.read_bytes()
    assert (
        SavedExchangeKeys.model_validate_json(ai._cipher().decrypt(encrypted)) == record
    )
    for name, secret in KEYS.items():
        assert record.keys[name].get_secret_value() == secret
        assert secret not in repr(record)
        assert secret.encode() not in encrypted
        assert secret not in str(record.status("api_key"))
    assert record.status("api_key")["masked_api_key"] == "••••1234"
    with pytest.raises(ValidationError) as exc:
        OkxKeys(**{**KEYS, "secret_key": KEYS["secret_key"] * 10})
    assert KEYS["secret_key"] not in repr(exc.value)
    store.delete("okx", "demo")
    store.delete("okx", "demo")
    assert store.load("okx", "demo") is None
    assert store.load("okx", "live") == record
    assert store.load("bybit", "demo") == record


@pytest.fixture
def api(tmp_path, monkeypatch):
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)
    settings = Settings(
        _env_file=None,
        ai_settings_dir=str(tmp_path),
        okx_rest_url="https://okx.invalid",
        m2_scheduler_enabled=False,
    )
    app = create_app(settings)
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}

    class _NoopDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetch(self, *args, **kwargs):
            return []

        async def fetchval(self, *args, **kwargs):
            return None

        async def execute(self, *args, **kwargs):
            return None

    @asynccontextmanager
    async def _acquire(*, timeout=None):
        yield _NoopDB()

    app.state.database = SimpleNamespace(pool=SimpleNamespace(acquire=_acquire))

    def connect(handler):
        def factory(settings, keys, env):
            client = OkxAdapter(
                settings.okx_rest_url,
                OkxKeys(**keys),
                env,
                transport=httpx.MockTransport(handler),
            )
            assert client._write_endpoints == frozenset()
            return client

        monkeypatch.setitem(
            EXCHANGES, "okx", replace(EXCHANGES["okx"], factory=factory)
        )
        return TestClient(app)

    yield connect
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def test_key_guards_and_missing_account(api):
    def unexpected(request):
        pytest.fail(f"Unexpected mock OKX call: {request.url.path}")

    client = api(unexpected)
    assert client.put(f"{ROOT}/keys/live", json={}).status_code == 422
    live = client.get(f"{ROOT}/account", params={"env": "live"})
    assert live.status_code == 404
    assert live.json() == {"detail": "还没有保存实盘密钥"}
    assert client.put(f"{ROOT}/keys/other", json=KEYS).status_code == 422
    assert client.delete(f"{ROOT}/keys/other").status_code == 422
    assert client.get(f"{ROOT}/account", params={"env": "other"}).status_code == 422
    assert client.put(f"{ROOT}/keys/demo", json=KEYS).status_code == 422
    assert client.delete(f"{ROOT}/keys/demo").status_code == 422
    assert client.get(f"{ROOT}/account", params={"env": "demo"}).status_code == 422
    assert client.get(f"{ROOT}/contracts", params={"env": "demo"}).status_code == 422
    invalid = client.put(f"{ROOT}/keys/live", json={**KEYS, "api_key": " "})
    assert invalid.status_code == 422
    assert all(secret not in invalid.text for secret in KEYS.values())
    missing = client.get(f"{ROOT}/account")
    assert missing.status_code == 404
    assert missing.json() == {"detail": "还没有保存实盘密钥"}
    assert client.delete(f"{ROOT}/keys/live").status_code == 204


def test_demo_bot_routes_removed_return_404(api):
    def unexpected(request):
        pytest.fail(f"Unexpected OKX request: {request.url.path}")

    client = api(unexpected)
    for method, path in (
        ("GET", f"{ROOT}/bot"),
        ("PUT", f"{ROOT}/bot"),
        ("POST", f"{ROOT}/bot/stop"),
        ("GET", f"{ROOT}/bot/trades"),
        ("GET", f"{ROOT}/bot/jev"),
        ("PUT", f"{ROOT}/bot/jev"),
        ("POST", f"{ROOT}/bot/jev/stop"),
    ):
        assert client.request(method, path).status_code == 404
        assert client.request(method, path, params={"env": "demo"}).status_code == 404


def test_exchange_list_and_unavailable_adapters(api):
    def unexpected(request):
        pytest.fail(f"Unexpected mock OKX call: {request.url.path}")

    client = api(unexpected)
    response = client.get(EXCHANGES_URL)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    listed = response.json()
    assert [(row["id"], row["name"], row["supported"]) for row in listed] == [
        ("okx", "OKX", True),
        ("binance", "Binance", True),
        ("bybit", "Bybit", False),
        ("bitget", "Bitget", False),
    ]
    assert [field["id"] for field in listed[0]["fields"]] == [
        "api_key",
        "secret_key",
        "passphrase",
    ]
    assert [field["id"] for field in listed[1]["fields"]] == ["api_key", "secret_key"]
    for row in listed:
        assert row["envs"] == ["live"]
        assert set(row["status"]) == set(row["envs"])
        assert not any(slot["configured"] for slot in row["status"].values())
    for exchange_id, status, message in (
        ("unknown", 404, "不支持这个交易所"),
        ("bybit", 400, "暂未支持 Bybit"),
    ):
        root = f"{EXCHANGES_URL}/{exchange_id}"
        for result in (
            client.put(f"{root}/keys/live", json=KEYS),
            client.delete(f"{root}/keys/live"),
            client.get(f"{root}/account"),
        ):
            assert result.status_code == status
            assert result.json()["error"]["message"] == message


def test_registered_adapter_uses_same_routes_and_separate_cache(api, monkeypatch):
    class FakeAdapter:
        def __init__(self, env):
            self.env = env

        async def account_config(self):
            return {
                "uid": None,
                "acct_lv": None,
                "pos_mode": None,
                "perm": "read",
                "ip": "203.0.113.1",
                "label": None,
            }

        async def balance(self):
            calls.append(self.env)
            return {
                "total_eq": 125.0 if self.env == "live" else 250.0,
                "avail_usdt": 100.0,
                "upl": None,
            }

        async def positions(self):
            return []

        async def pending_orders(self):
            return []

        async def fills(self, days=7):
            return []

    def okx_response(request):
        data = [{"totalEq": "10"}] if request.url.path == BALANCE else []
        if request.url.path == CONFIG:
            data = [{"perm": "read", "ip": "203.0.113.1"}]
        return httpx.Response(200, json={"code": "0", "data": data})

    calls = []
    client = api(okx_response)
    monkeypatch.setitem(
        EXCHANGES,
        "bybit",
        replace(
            EXCHANGES["bybit"],
            envs=("live", "testnet"),
            factory=lambda settings, keys, env: FakeAdapter(env),
        ),
    )
    alternative = f"{EXCHANGES_URL}/bybit"
    assert client.put(f"{ROOT}/keys/live", json=KEYS).status_code == 200
    assert client.put(f"{alternative}/keys/live", json=KEYS).status_code == 422
    keys = {name: KEYS[name] for name in ("api_key", "secret_key")}
    for env in ("live", "testnet"):
        assert client.put(f"{alternative}/keys/{env}", json=keys).status_code == 200

    for root, env, expected in (
        (ROOT, "live", 10.0),
        (alternative, "live", 125.0),
        (alternative, "testnet", 250.0),
        (alternative, "live", 125.0),
    ):
        result = client.get(f"{root}/account", params={"env": env})
        assert result.status_code == 200
        assert result.json()["balance"]["total_eq"] == expected
    assert calls == ["live", "testnet"]


@pytest.mark.parametrize(
    ("failure", "status", "message"),
    [
        ("withdraw", 400, "这个密钥带提现权限，不能保存。"),
        ("auth", 400, "OKX 拒绝了这个密钥：Invalid key"),
        ("network", 502, "无法读取 OKX 响应"),
    ],
)
def test_failed_validation_leaves_slot_empty(api, failure, status, message, caplog):
    caplog.set_level(logging.DEBUG)

    def respond(request):
        assert request.url.path == CONFIG
        assert "x-simulated-trading" not in request.headers
        if failure == "network":
            raise httpx.ConnectError(KEYS["secret_key"], request=request)
        if failure == "auth":
            return httpx.Response(
                401,
                json={
                    "code": "50111",
                    "msg": "Invalid key "
                    + " ".join((*KEYS.values(), request.headers["OK-ACCESS-SIGN"])),
                    "data": [],
                },
            )
        return httpx.Response(
            200, json={"code": "0", "data": [{"perm": "read,trade,withdraw"}]}
        )

    client = api(respond)
    response = client.put(f"{ROOT}/keys/live", json=KEYS)
    assert response.status_code == status
    assert message in response.json()["error"]["message"]
    assert all(
        secret not in response.text and secret not in caplog.text
        for secret in KEYS.values()
    )
    assert not client.get(EXCHANGES_URL).json()[0]["status"]["live"]["configured"]


def test_account_mapping_cache_failure_and_delete(api, monkeypatch):
    calls = []
    time = 0.0
    fail_positions = False
    monkeypatch.setattr(exchange, "monotonic", lambda: time)
    data = {
        CONFIG: [
            {
                "uid": "987654321",
                "acctLv": "2",
                "posMode": "net_mode",
                "perm": "read,trade",
                "ip": "203.0.113.1",
                "label": "fixture " + KEYS["passphrase"],
            }
        ],
        BALANCE: [
            {
                "totalEq": "1500.5",
                "upl": "-3.4",
                "details": [
                    {"ccy": "BTC", "availBal": "9"},
                    {"ccy": "USDT", "availBal": "850"},
                ],
            }
        ],
        POSITIONS: [
            {
                "instId": "BTC-USDT-SWAP",
                "posSide": "net",
                "pos": "-2",
                "notionalUsd": "1800.1",
                "avgPx": "88000",
                "markPx": "89000",
                "upl": "-3.4",
                "uplRatio": "-0.0034",
                "lever": "5",
                "liqPx": "",
                "mgnMode": "cross",
            }
        ],
        ORDERS: [
            {
                "instId": "ETH-USDT-SWAP",
                "side": "buy",
                "posSide": "long",
                "ordType": "limit",
                "px": "3000",
                "sz": "4",
                "accFillSz": "1",
                "state": "partially_filled",
                "cTime": "1796889600123",
            }
        ],
        FILLS: [
            {
                "instId": "SOL-USDT-SWAP",
                "side": "sell",
                "posSide": "short",
                "fillPx": "100",
                "fillSz": "3",
                "fee": "-0.1",
                "feeCcy": "USDT",
                "ts": "1796889600456",
            }
        ],
    }

    def respond(request):
        path = request.url.path
        calls.append(path)
        assert request.method == "GET"
        assert "x-simulated-trading" not in request.headers
        if path in {POSITIONS, ORDERS, FILLS}:
            assert request.url.params["instType"] == "SWAP"
        if path == POSITIONS and fail_positions:
            raise httpx.ReadTimeout("timeout", request=request)
        return httpx.Response(200, json={"code": "0", "data": data[path]})

    client = api(respond)
    saved = client.put(f"{ROOT}/keys/live", json=KEYS)
    assert saved.status_code == 200, saved.text
    assert saved.json()["masked_api_key"] == "••••1234"
    assert saved.json()["ip_bound"] is True
    assert saved.json()["label"] == "fixture ••••"
    status = client.get(EXCHANGES_URL)
    assert status.json()[0]["status"]["live"] == saved.json()
    assert calls == [CONFIG]
    calls.clear()
    account_url = f"{ROOT}/account?env=live"
    response = client.get(account_url)
    assert response.status_code == 200, response.text
    account = response.json()
    assert account["env"] == "live"
    assert account["config"] == {
        "uid_tail": "4321",
        "acct_lv": "2",
        "pos_mode": "net_mode",
    }
    assert account["balance"] == {"total_eq": 1500.5, "avail_usdt": 850.0, "upl": -3.4}
    assert account["positions"] == [
        {
            "inst_id": "BTC-USDT-SWAP",
            "side": "short",
            "size": 2.0,
            "notional_usd": 1800.1,
            "avg_px": 88000.0,
            "mark_px": 89000.0,
            "upl": -3.4,
            "upl_ratio": -0.0034,
            "lever": 5.0,
            "liq_px": None,
            "margin_mode": "cross",
        }
    ]
    assert account["orders"][0]["filled"] == 1.0
    assert account["orders"][0]["created_at"] == 1796889600123.0
    assert account["fills"][0]["fee"] == -0.1
    assert account["fills"][0]["ts"] == 1796889600456.0
    for result in (saved, status, response):
        assert all(secret not in result.text for secret in KEYS.values())
    time = 9.9
    assert client.get(account_url).json() == account
    assert sorted(calls) == sorted(data)
    time = 10.0
    fail_positions = True
    error = client.get(account_url)
    assert error.status_code == 502
    assert "持仓读取失败" in error.json()["error"]["message"]
    fail_positions = False
    assert client.get(account_url).status_code == 200
    assert client.delete(f"{ROOT}/keys/live").status_code == 204
    assert client.delete(f"{ROOT}/keys/live").status_code == 204
    assert client.get(account_url).status_code == 404


async def test_fills_follows_after_cursor_and_caps_at_five_pages(monkeypatch):
    monkeypatch.setattr(okx_client, "datetime", FixedClock)
    cursors = []

    def respond(request):
        assert request.url.path == FILLS
        assert request.url.params["begin"] == str(
            int(NOW.timestamp() * 1000) - 7 * 86400000
        )
        assert request.url.params["limit"] == "100"
        cursors.append(request.url.params.get("after"))
        page = len(cursors)
        rows = [{"billId": str(1000 - page * 100 - row)} for row in range(100)]
        return httpx.Response(200, json={"code": "0", "data": rows})

    client = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
    )
    assert len(await client.fills()) == 500
    assert cursors == [None, "801", "701", "601", "501"]


@pytest.mark.parametrize(
    ("config", "message"),
    [
        (
            {"perm": "read_only", "ip": ""},
            "实盘密钥必须绑定服务器出口 IP，请在 OKX 绑定后重试。",
        ),
        ({"ip": "203.0.113.1"}, "读不到这个密钥的权限，无法确认安全，未保存。"),
        (
            {"perm": " ", "ip": "203.0.113.1"},
            "读不到这个密钥的权限，无法确认安全，未保存。",
        ),
    ],
)
def test_live_key_requires_permissions_and_bound_ip(api, config, message):
    def respond(request):
        assert request.url.path == CONFIG
        assert "x-simulated-trading" not in request.headers
        return httpx.Response(200, json={"code": "0", "data": [config]})

    client = api(respond)
    result = client.put(f"{ROOT}/keys/live", json=KEYS)
    assert result.status_code == 400
    assert result.json()["error"]["message"] == message
    assert not client.get(EXCHANGES_URL).json()[0]["status"]["live"]["configured"]


def test_contracts_and_account_caches_on_live_slot(api, monkeypatch):
    now = 0
    monkeypatch.setattr(exchange, "monotonic", lambda: now)
    calls = []
    fail_contracts = False

    def respond(request):
        path = request.url.path
        calls.append(path)
        assert request.method == "GET"
        assert "x-simulated-trading" not in request.headers
        if path == CONFIG:
            data = [{"perm": "read_only", "ip": "203.0.113.1"}]
        elif path == BALANCE:
            data = [{"totalEq": "25"}]
        elif path == "/api/v5/account/instruments":
            assert request.url.raw_path == b"/api/v5/account/instruments?instType=SWAP"
            assert request.headers["OK-ACCESS-SIGN"]
            if fail_contracts:
                raise httpx.ReadTimeout("timeout", request=request)
            data = [
                {"instId": "SOL-USDT-SWAP", "state": "live"},
                {"instId": "ADA-USDT-SWAP", "state": "suspend"},
                {"instId": "BTC-USDT-SWAP", "state": "live"},
                {"instId": "XRP-USDT-SWAP", "state": "live"},
            ]
        else:
            data = []
        return httpx.Response(200, json={"code": "0", "data": data})

    @asynccontextmanager
    async def _noop_tx():
        yield

    db = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[
                {"symbol": f"{symbol}-USDT-SWAP"} for symbol in ("XRP", "SOL", "ADA")
            ]
        ),
        transaction=_noop_tx,
        fetchval=AsyncMock(return_value=None),
        execute=AsyncMock(return_value=None),
    )

    @asynccontextmanager
    async def acquire(*, timeout):
        assert timeout > 0
        yield db

    client = api(respond)
    monkeypatch.setattr(
        client.app.state,
        "database",
        SimpleNamespace(pool=SimpleNamespace(acquire=acquire)),
        raising=False,
    )
    endpoint = f"{ROOT}/contracts"
    assert client.get(endpoint, params={"env": "other"}).status_code == 422
    assert client.get(endpoint, params={"env": "demo"}).status_code == 422
    assert client.get(endpoint, params={"env": "live"}).status_code == 404
    assert client.get(endpoint).status_code == 404
    assert calls == []

    def snapshot():
        account = client.get(f"{ROOT}/account")
        contracts = client.get(endpoint)
        assert account.status_code == contracts.status_code == 200
        assert contracts.headers["Cache-Control"] == "no-store"
        return account.json(), contracts.json()

    live_keys = {key: value + "-live" for key, value in KEYS.items()}
    assert client.put(f"{ROOT}/keys/live", json=live_keys).status_code == 200
    live = snapshot()
    assert live[0]["balance"]["total_eq"] == 25
    assert live[1] == {
        "env": "live",
        "fetched_at": live[1]["fetched_at"],
        "tracked": 3,
        "tradable": 2,
        "missing": ["ADA-USDT-SWAP"],
    }
    assert db.fetch.await_count == 1
    query, start, end = db.fetch.call_args.args
    assert "feature_hourly" in query and "candles_only" in query
    assert (end - start).days == 1
    assert db.fetch.call_args.kwargs["timeout"] > 0

    calls.clear()
    assert snapshot() == live
    assert calls == []

    # Replace live key -> cache invalidated, fresh read on next snapshot.
    assert client.put(f"{ROOT}/keys/live", json=KEYS).status_code == 200
    calls.clear()
    snapshot()
    assert db.fetch.await_count == 2
    assert "/api/v5/account/instruments" in calls

    time_saved = 3600
    fail_contracts = True
    now = time_saved - 1
    assert client.get(endpoint).status_code == 200
    now = time_saved
    error = client.get(endpoint)
    assert error.status_code == 502
    assert "可交易合约读取失败" in error.json()["error"]["message"]

    assert client.delete(f"{ROOT}/keys/live").status_code == 204
    assert client.get(endpoint, params={"env": "live"}).status_code == 404
    assert client.get(f"{ROOT}/account", params={"env": "live"}).status_code == 404


@pytest.mark.parametrize(("size", "side"), [("2", "long"), ("-2", "short")])
async def test_net_position_reports_operable_direction(size, side):
    def respond(request):
        assert request.url.path == POSITIONS
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "instId": "SOL-USDT-SWAP",
                        "posSide": "net",
                        "pos": size,
                        "mgnMode": "isolated",
                    }
                ],
            },
        )

    client = OkxAdapter(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
    )
    (position,) = await client.positions()
    assert position["side"] == side
    assert position["size"] == 2


async def test_position_tiers_sends_inst_family_without_swap_suffix():
    seen_urls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        assert request.url.path == "/api/v5/public/position-tiers"
        assert request.url.params["instType"] == "SWAP"
        assert request.url.params["tdMode"] == "isolated"
        assert request.url.params["instFamily"] == "BTC-USDT"
        assert "instId" not in request.url.params
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "tier": "1",
                        "minSz": "0",
                        "maxSz": "15000",
                        "mmr": "0.02",
                        "maxLever": "10",
                    }
                ],
            },
        )

    client = OkxAdapter(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
    )
    rows = await client.position_tiers("BTC-USDT-SWAP")
    assert len(seen_urls) == 1
    assert rows[0]["mmr"] == "0.02"
    assert rows[0]["maxLever"] == "10"

"""Unit tests for the S8 3-layer OKX order lock under VENUE=binance."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.routes import exchange as exchange_route
from backend.config.key_store import KeyStore
from backend.config.settings import Settings, get_settings
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_client import (
    BINANCE_TRADING_DISABLED_MSG,
    OkxClient,
)
from backend.exchange.okx_keys import OkxKeys
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.trading.executor import AutoTrader

UTC = timezone.utc
NOW = datetime(2026, 12, 21, 14, 30, 0, tzinfo=UTC)


def _okx_keys() -> OkxKeys:
    return OkxKeys(
        api_key="test-api-key",
        secret_key="test-secret-key",
        passphrase="test-passphrase",
    )


def _bn_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        venue="binance",
        ai_settings_dir=str(tmp_path),
    )


def _save_live_key(tmp_path: Path, uid: str = "123456") -> SavedExchangeKeys:
    record = SavedExchangeKeys(
        keys={
            "api_key": "k-live",
            "secret_key": "s-live",
            "passphrase": "p-live",
        },
        perm="read_only,trade",
        ip="203.0.113.9",
        label="live-key",
        uid=uid,
        saved_at=NOW,
    )
    ExchangeKeyStore(KeyStore(tmp_path)).save("okx", "live", record)
    return record


async def test_layer1_okx_client_blocks_all_writes_but_allows_reads(monkeypatch):
    seen_requests: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append((request.method, request.url.path))
        if request.url.path == "/api/v5/account/balance":
            return httpx.Response(200, json={"code": "0", "data": [{"totalEq": "500"}]})
        if request.url.path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": []})
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(200, json={"code": "0", "data": [{"uid": "123456"}]})
        raise AssertionError(
            f"Unexpected HTTP write request: {request.method} {request.url.path}"
        )

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        "backend.exchange.okx_client.get_settings",
        lambda: Settings(_env_file=None, venue="binance"),
    )

    # Client relying on get_settings().venue == 'binance'
    client = OkxClient(
        "https://www.okx.com",
        _okx_keys(),
        "live",
        transport=transport,
        allow_live_writes=True,
    )
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await client.set_leverage("BTC-USDT-SWAP", "long", lever=3)
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await client.place_order(
            "BTC-USDT-SWAP", "buy", "long", Decimal("1"), "cl1", None, Decimal("50000")
        )
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await client.close_position("BTC-USDT-SWAP", "long")
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await client._post("/api/v5/trade/order", {"instId": "BTC-USDT-SWAP"})

    # Zero HTTP requests were made for any write attempt.
    assert seen_requests == []

    # Read endpoints (balance, positions, account_config) STILL work!
    bal = await client.balance()
    pos = await client.positions()
    cfg = await client.account_config()
    assert bal["totalEq"] == "500"
    assert pos == []
    assert cfg["uid"] == "123456"
    assert [m for m, _ in seen_requests] == ["GET", "GET", "GET"]

    # Explicit venue="binance" also blocks writes even if global settings is okx.
    get_settings.cache_clear()
    explicit_client = OkxClient(
        "https://www.okx.com",
        _okx_keys(),
        "live",
        transport=transport,
        allow_live_writes=True,
        venue="binance",
    )
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await explicit_client.place_order(
            "BTC-USDT-SWAP", "buy", "long", Decimal("1"), "cl2", None, Decimal("50000")
        )


async def test_layer2_executor_refuses_every_order_path_even_when_db_armed(
    tmp_path: Path,
):
    _save_live_key(tmp_path)
    trader = AutoTrader(_bn_settings(tmp_path))

    class ExplodingClient:
        def __getattr__(self, name):
            async def _boom(*args, **kwargs):
                raise AssertionError(
                    f"Exchange call {name} must NEVER happen on Binance"
                )

            return _boom

    class ArmedDB:
        def __init__(self):
            self.calls: list[str] = []

        async def fetchval(self, sql, *args, **kwargs):
            self.calls.append(sql)
            return True

        async def fetchrow(self, sql, *args, **kwargs):
            self.calls.append(sql)
            if "trade_bot_settings" in sql:
                return {"jev_enabled": True, "allow_long": True, "allow_short": True}
            return None

        async def fetch(self, sql, *args, **kwargs):
            self.calls.append(sql)
            return []

        async def execute(self, sql, *args, **kwargs):
            self.calls.append(sql)
            return None

    class ExplodingPool:
        @asynccontextmanager
        async def acquire(self):
            raise AssertionError(
                "tick_jev must return before touching DB/OKX on Binance"
            )
            yield  # pragma: no cover

    # 1. tick_jev returns cleanly without touching DB or OKX.
    await trader.tick_jev(ExplodingPool(), decision_id=42)

    # 2. tradable_symbols returns None without touching OKX.
    assert await trader.tradable_symbols(None, "live") is None

    # 3. _tick_jev_locked raises before any DB/OKX call.
    db = ArmedDB()
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await trader._tick_jev_locked(db, decision_id=42)
    assert db.calls == []

    # 4. open_jev_candidates raises before any DB/OKX call.
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await trader.open_jev_candidates(
            db,
            ExplodingClient(),
            {"jev_enabled": True, "allow_long": True},
            42,
            [],
            NOW,
        )
    assert db.calls == []

    # 5. _submit raises before any OKX call.
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await trader._submit(
            db,
            ExplodingClient(),
            {"auto_leverage": 2},
            1,
            "SOL-USDT-SWAP",
            "long",
            "spj123",
            NOW,
        )

    # 6. reconcile (close_position path) raises before any OKX call.
    active_trade = {
        "id": 9,
        "symbol": "SOL-USDT-SWAP",
        "side": "long",
        "opened_at": NOW - timedelta(hours=50),
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "source": "jev",
    }
    open_pos = [
        {
            "inst_id": "SOL-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 10.0,
        }
    ]
    with pytest.raises(RuntimeError, match=BINANCE_TRADING_DISABLED_MSG):
        await trader.reconcile(db, ExplodingClient(), [active_trade], open_pos, NOW)


async def test_layer2_runtime_pick_slots_skips_trader_on_binance(monkeypatch):
    redis_store: dict[str, str] = {}
    trader_calls: list[str] = []

    class FakeRedis:
        async def set(self, key: str, val: str, ex: int | None = None):
            redis_store[key] = val

    class FakeDB:
        async def fetch(self, sql, *args):
            assert "trade_bot_trades" not in sql
            return []

        async def fetchrow(self, sql, *args):
            assert "trade_bot_settings" not in sql
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    seen_venues: list[str] = []

    async def fake_run_slots(db, now, *, state=None, venue="okx"):
        seen_venues.append(venue)
        assert venue == "binance"
        return {
            "slots": [
                slots.ActiveSlot(
                    event_id=None,
                    slot_index=1,
                    symbol="SOL-USDT-SWAP",
                    direction="long",
                    entered_at=now - timedelta(minutes=5),
                    enter_reason="s1_slow",
                    rule_tier=1,
                    rule_sources=["s1_slow"],
                    rule_tags=[slots.S1_RULE_TAG],
                    strength=1.2,
                    price_at_enter=100.0,
                    current_price=102.0,
                    snapshot={"vol_24h_usd": 5_000_000.0},
                )
            ],
            "updated_at": now,
            "sample_n": 0,
            "short_sample_n": 0,
            "membership_changed": True,
        }

    async def _noop_async(*args, **kwargs):
        return 0

    async def fake_record(db, **kwargs):
        return 7, [], [{"symbol": "SOL-USDT-SWAP", "direction": "long"}]

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = FakeRedis()
    runtime.settings = Settings(_env_file=None, venue="binance")
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()

    async def boom_tradable(*args, **kwargs):
        trader_calls.append("tradable")
        raise AssertionError("tradable_symbols must not be called on Binance")

    async def boom_tick_jev(*args, **kwargs):
        trader_calls.append("tick_jev")
        raise AssertionError("tick_jev must not be called on Binance")

    def boom_known(*args, **kwargs):
        trader_calls.append("known_open_position_symbols")
        raise AssertionError(
            "known_open_position_symbols must not be called on Binance"
        )

    runtime.trader = SimpleNamespace(
        tradable_symbols=boom_tradable,
        tick_jev=boom_tick_jev,
        known_open_position_symbols=boom_known,
    )

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", _noop_async)
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", fake_record)

    await runtime.pick_slots_tick()
    assert seen_venues == ["binance"]
    assert trader_calls == []
    assert f"binance:{slots.PICK_SLOTS_REDIS_KEY}" in redis_store
    assert slots.PICK_SLOTS_REDIS_KEY not in redis_store


def test_layer3_exchange_api_refuses_arm_allows_stop_and_reads_without_binance_prices(
    tmp_path: Path, monkeypatch
):
    _save_live_key(tmp_path)
    executed_sql: list[str] = []
    okx_calls: list[str] = []

    class FakeDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchrow(self, sql, *args, **kwargs):
            executed_sql.append(sql)
            if "FROM trade_bot_settings" in sql:
                return {
                    "jev_enabled": True,
                    "allow_long": True,
                    "allow_short": False,
                    "order_source": "jev",
                    "auto_leverage": 3,
                    "long_leverage": 3,
                    "short_leverage": 3,
                    "jev_max_positions": 5,
                    "pct": Decimal("0.05"),
                    "max_notional_usdt": Decimal("100"),
                    "daily_loss_pct": Decimal("0.03"),
                    "cooldown_hours": 24,
                    "consecutive_errors": 0,
                    "disarm_reason": None,
                    "armed_at": NOW,
                    "disarmed_at": None,
                    "last_run": NOW,
                }
            if "INSERT INTO trade_bot_settings" in sql:
                return {
                    "armed": False,
                    "allow_long": False,
                    "allow_short": False,
                    "order_source": "jev",
                    "auto_leverage": 3,
                    "long_leverage": 3,
                    "short_leverage": 3,
                    "pct": Decimal("0.05"),
                    "max_notional_usdt": Decimal("100"),
                    "max_positions": 5,
                    "jev_max_positions": 5,
                    "daily_loss_pct": Decimal("0.03"),
                    "cooldown_hours": 24,
                    "consecutive_errors": 0,
                    "disarm_reason": "user_stop",
                    "armed_at": NOW,
                    "disarmed_at": NOW,
                }
            return {
                "total_realized": Decimal("10"),
                "closed_count": 1,
                "wins": 1,
                "losses": 0,
                "fees_funding": Decimal("-0.5"),
                "since": NOW - timedelta(days=1),
            }

        async def fetch(self, sql, *args, **kwargs):
            executed_sql.append(sql)
            assert sql != exchange_route.JEV_LIVE_PRICES_SQL, (
                "JEV_LIVE_PRICES_SQL must NEVER run on Binance"
            )
            if "status IN ('pending', 'open')" in sql:
                return [
                    {
                        "id": 1,
                        "symbol": "BTC-USDT-SWAP",
                        "side": "long",
                        "status": "open",
                        "entry_px": Decimal("90000"),
                        "ref_px": Decimal("90000"),
                        "size": Decimal("1"),
                        "sl_px": Decimal("81000"),
                        "opened_at": NOW - timedelta(hours=1),
                        "created_at": NOW - timedelta(hours=1),
                        "source": "jev",
                        "exit_signal": None,
                    }
                ]
            return []

        async def fetchval(self, sql, *args, **kwargs):
            executed_sql.append(sql)
            return Decimal("0")

        async def execute(self, sql, *args, **kwargs):
            executed_sql.append(sql)
            return None

    class FakeReadOnlyOkxClient:
        async def account_config(self):
            okx_calls.append("account_config")
            return {"uid": "123456", "acct_lv": "2", "pos_mode": "long_short_mode"}

        async def balance(self):
            okx_calls.append("balance")
            return {"total_eq": 1000.0, "avail_usdt": 800.0, "upl": 25.0}

        async def positions(self):
            okx_calls.append("positions")
            return [
                {
                    "inst_id": "BTC-USDT-SWAP",
                    "side": "long",
                    "margin_mode": "isolated",
                    "size": 1.0,
                    "mark_px": 91234.5,
                    "upl": 25.0,
                    "upl_ratio": 0.025,
                }
            ]

        async def pending_orders(self):
            okx_calls.append("pending_orders")
            return []

        async def fills(self):
            okx_calls.append("fills")
            return []

    async def boom_exits(*args, **kwargs):
        raise AssertionError(
            "evaluate_live_exit_signals must not mix Binance signals with OKX"
        )

    monkeypatch.setattr(exchange_route, "evaluate_live_exit_signals", boom_exits)
    monkeypatch.setattr(
        exchange_route,
        "_client",
        lambda request, adapter, keys, env: FakeReadOnlyOkxClient(),
    )

    app = FastAPI()
    app.state.settings = _bn_settings(tmp_path)
    app.include_router(exchange_route.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: "admin"
    app.dependency_overrides[get_db] = lambda: FakeDB()
    client = TestClient(app)

    # 1. Arming (enabled=True) -> HTTP 403 before any DB/OKX call!
    res_arm = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={"enabled": True, "allow_long": True, "confirm": "开启实盘自动交易"},
    )
    assert res_arm.status_code == 403
    assert BINANCE_TRADING_DISABLED_MSG in res_arm.json()["detail"]
    assert executed_sql == []
    assert okx_calls == []

    # 2. Modifying trading settings (e.g. leverage) -> HTTP 403!
    res_cfg = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={"enabled": False, "auto_leverage": 5},
    )
    assert res_cfg.status_code == 403
    assert BINANCE_TRADING_DISABLED_MSG in res_cfg.json()["detail"]
    assert executed_sql == []

    # 3. Disabling via PUT (enabled=False) -> HTTP 200 succeeds!
    res_disable = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={"enabled": False, "allow_long": False, "allow_short": False},
    )
    assert res_disable.status_code == 200
    assert res_disable.json()["armed"] is False

    # 4. Stop endpoint -> HTTP 200 succeeds!
    res_stop = client.post("/api/exchanges/okx/bot/live-auto/stop")
    assert res_stop.status_code == 200
    assert res_stop.json()["armed"] is False

    # 5. GET live-auto status -> HTTP 200, omits JEV_LIVE_PRICES_SQL, uses OKX mark_px,
    #    includes venue/trading_disabled/trading_disabled_reason.
    res_status = client.get("/api/exchanges/okx/bot/live-auto")
    assert res_status.status_code == 200
    body = res_status.json()
    assert body["venue"] == "binance"
    assert body["trading_disabled"] is True
    assert body["trading_disabled_reason"] == BINANCE_TRADING_DISABLED_MSG
    assert body["positions"][0]["current_px"] == pytest.approx(91234.5)
    assert exchange_route.JEV_LIVE_PRICES_SQL not in executed_sql

    # 6. GET read-only OKX account -> HTTP 200 still works!
    res_acct = client.get("/api/exchanges/okx/account")
    assert res_acct.status_code == 200
    assert res_acct.json()["balance"]["total_eq"] == 1000.0

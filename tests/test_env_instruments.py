"""Tests for live OKX instrument catalog and tradable symbol lookup."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from backend.config.key_store import KeyStore
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_client import OkxUnavailable
from backend.trading import executor

UTC = timezone.utc
T0 = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)


def _settings_obj(tmp_path: Path):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://www.okx.com",
    )


def _save_okx_key(tmp_path: Path, uid: str = "123456"):
    store = ExchangeKeyStore(KeyStore(tmp_path))
    record = SavedExchangeKeys(
        keys={
            "api_key": "k-live",
            "secret_key": "s-live",
            "passphrase": "p-live",
        },
        perm="read_only,trade",
        ip="203.0.113.9",
        label="lbl-live",
        uid=uid,
        saved_at=T0,
    )
    store.save("okx", "live", record)
    return record


async def test_live_catalog_caches_1h_and_uses_live_sizing(tmp_path: Path, monkeypatch):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    monkeypatch.setattr(executor, "_update", lambda db, tid, **kw: asyncio.sleep(0))

    live_inst_calls = 0
    live_orders: list[tuple] = []

    class LiveClient:
        async def instruments(self):
            nonlocal live_inst_calls
            live_inst_calls += 1
            return [
                {
                    "instId": "SHARED-USDT-SWAP",
                    "state": "live",
                    "ctVal": "1",
                    "lotSz": "1",
                    "minSz": "1",
                    "tickSz": "0.01",
                },
                {
                    "instId": "LIVEONLY-USDT-SWAP",
                    "state": "live",
                    "ctVal": "1",
                    "lotSz": "1",
                    "minSz": "1",
                    "tickSz": "0.01",
                },
            ]

        async def ticker(self, sym):
            return {"last": "10"}

        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def positions(self):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def place_order(self, *args):
            live_orders.append(args)
            return {"ordId": "live-1"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            return None

        async def fetchrow(self, sql, *args):
            if "bn_symbols" in sql:
                sym = args[0]
                return {
                    "symbol": sym,
                    "binance_symbol": sym.replace("-USDT-SWAP", "USDT"),
                    "status": "active",
                    "okx_symbol": sym,
                    "okx_price_mult": 1,
                    "okx_checked_at": T0,
                }
            if "bn_kline_1m" in sql:
                return {"close": Decimal("10"), "time": T0}
            return None

        async def fetch(self, sql, *args):
            return []

    fake_db = FakeDB()
    live_settings = {
        "pct": Decimal("0.05"),
        "max_notional_usdt": Decimal("100"),
        "auto_leverage": 1,
    }

    ok_live1 = await trader._submit(
        fake_db,
        LiveClient(),
        live_settings,
        2,
        "LIVEONLY-USDT-SWAP",
        "long",
        "cl-live-1",
        T0,
    )
    assert ok_live1 is True
    assert live_inst_calls == 1
    assert live_orders[0][3] == Decimal("20")

    ok_live2 = await trader._submit(
        fake_db,
        LiveClient(),
        live_settings,
        3,
        "SHARED-USDT-SWAP",
        "long",
        "cl-live-2",
        T0,
    )
    assert ok_live2 is True
    assert live_inst_calls == 1
    assert live_orders[1][3] == Decimal("20")


async def test_tradable_symbols_caches_1h_filters_state_and_fails_closed(
    tmp_path: Path, monkeypatch, caplog
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))

    # 1) Non-live env fails closed (empty set) without warning or exchange call.
    assert await trader.tradable_symbols(None, "demo") == set()

    # 2) No saved live key -> fails closed (empty set) and warns only once per hour.
    with caplog.at_level("WARNING", logger=executor.log.name):
        assert await trader.tradable_symbols(None, "live") == set()
        assert await trader.tradable_symbols(None, "live") == set()
    missing_warns = [r for r in caplog.records if "tradable_symbols(live)" in r.message]
    assert len(missing_warns) == 1

    # 3) Saved key + failing client -> fails closed (empty set) and warns once/hour.
    _save_okx_key(tmp_path, uid="999")
    trader._tradable_warn_until = 0.0
    err_calls = 0

    class FailingClient:
        async def instruments(self):
            nonlocal err_calls
            err_calls += 1
            raise OkxUnavailable("boom")

    monkeypatch.setattr(trader, "_client_for", lambda saved: FailingClient())
    caplog.clear()
    with caplog.at_level("WARNING", logger=executor.log.name):
        assert await trader.tradable_symbols(None, "live") == set()
        assert await trader.tradable_symbols(None, "live") == set()
    assert err_calls == 2
    live_warns = [r for r in caplog.records if "tradable_symbols(live)" in r.message]
    assert len(live_warns) == 1

    # 4) Healthy client -> returns only state=='live' instIds and caches for 1h.
    ok_calls = 0

    class OkClient:
        async def instruments(self):
            nonlocal ok_calls
            ok_calls += 1
            return [
                {"instId": "BTC-USDT-SWAP", "state": "live"},
                {"instId": "AAA-USDT-SWAP", "state": "live"},
                {"instId": "SUSP-USDT-SWAP", "state": "suspend"},
            ]

    monkeypatch.setattr(trader, "_client_for", lambda saved: OkClient())
    syms1 = await trader.tradable_symbols(None, "live")
    syms2 = await trader.tradable_symbols(None, "live")
    assert syms1 == {"BTC-USDT-SWAP", "AAA-USDT-SWAP"}
    assert syms2 == syms1
    assert ok_calls == 1

"""Pure demo trading rules and scheduler failure isolation."""

import hashlib
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from backend.features import runtime as runtime_module
from backend.trading.executor import _matching_algo, client_order_id
from backend.trading.sizing import bracket_prices, contract_size


def test_client_order_id_is_stable():
    hour = datetime(2026, 12, 10, 8, tzinfo=UTC)
    symbol = "SOL-USDT-SWAP"
    condition = UUID(int=123)
    key = f"{hour}|{symbol}|{condition}|demo".encode()
    assert (
        client_order_id(hour, symbol, condition)
        == "sp" + hashlib.sha256(key).hexdigest()[:30]
    )
    assert client_order_id(hour, symbol, condition) != client_order_id(
        hour, symbol, UUID(int=124)
    )


@pytest.mark.parametrize(
    "side, expected", [("long", ("111", "95")), ("short", ("90", "106"))]
)
def test_tick_rounding_is_outward(side, expected):
    assert bracket_prices(Decimal("100.5"), Decimal("1"), side) == tuple(
        map(Decimal, expected)
    )


def test_contract_size_rounds_down_and_enforces_minimum():
    args = tuple(map(Decimal, ("1000", "0.1", "12", "1", "0.5")))
    assert contract_size(*args, Decimal("8")) == Decimal("8")
    assert contract_size(*args, Decimal("8.5")) is None


async def test_okx_failure_leaves_hourly_scoring_committed(monkeypatch, caplog):
    hour = datetime(2026, 12, 10, 8, tzinfo=UTC)
    run_id = UUID(int=123)
    phases = []
    runtime = runtime_module.M2Runtime.__new__(runtime_module.M2Runtime)
    runtime.settings = SimpleNamespace(legacy_library_enabled=True)
    runtime.stopping = False
    runtime.running = set()
    db = object()

    @asynccontextmanager
    async def acquire():
        yield db

    runtime.pool = SimpleNamespace(acquire=acquire)
    replay = AsyncMock()
    monkeypatch.setattr(runtime_module.real_replay, "replay", replay)
    monkeypatch.setattr(
        runtime_module,
        "score_hour",
        AsyncMock(
            return_value={
                "skipped": False,
                "hour": hour,
                "models": [],
                "symbols": 0,
                "eligible": 0,
                "filled": 0,
                "cpu_seconds": 0,
                "scan_run_id": run_id,
            }
        ),
    )

    async def job(name, callback, *, with_connection):
        await callback(object())
        phases.append("score committed")

    async def client_call(*args, **kwargs):
        assert kwargs == {"hour": hour, "run_id": run_id}
        phases.append("OKX failure")
        raise RuntimeError("fake OKX client is down")

    runtime._job = job
    runtime.demo_trader = SimpleNamespace(tick=client_call)
    await runtime.opportunity_score_tick()
    assert phases == ["score committed", "OKX failure"]
    assert "demo_trade_bot failed" in caplog.text
    replay.assert_awaited_once()
    assert replay.call_args.args[0] is db
    assert not runtime.running


def test_prefer_linked_algo_over_price_and_time_match():
    stamp = datetime(2026, 12, 10, 8, tzinfo=UTC)
    trade = {"symbol": "TEST", "tp_px": Decimal(110), "sl_px": Decimal(95)}
    fallback = {
        "instId": "TEST",
        "uTime": str(int(stamp.timestamp() * 1000)),
        "actualSide": "sl",
        "tpTriggerPx": "110",
        "slTriggerPx": "95",
    }
    linked = {
        **fallback,
        "actualSide": "tp",
        "algoClOrdId": "bracket1",
        "uTime": str(int((stamp - timedelta(minutes=3)).timestamp() * 1000)),
    }
    order = {"attachAlgoOrds": [{"attachAlgoClOrdId": "bracket1"}]}
    assert _matching_algo(trade, [fallback, linked], order, stamp) == linked
    assert _matching_algo(trade, [fallback, linked], {}, stamp) == fallback


async def test_close_with_failed_trigger_lookup_is_retried_by_backfill(monkeypatch):
    from backend.trading import executor

    stamp = datetime(2026, 12, 10, 8, tzinfo=UTC)
    trade = {
        "id": 1,
        "symbol": "TEST",
        "side": "long",
        "entry_px": Decimal(100),
        "tp_px": Decimal(110),
        "sl_px": Decimal(95),
        "opened_at": stamp - timedelta(hours=1),
        "close_requested_at": None,
        "cl_ord_id": "entry",
    }
    row = {
        "instId": "TEST",
        "direction": "long",
        "uTime": str(int(stamp.timestamp() * 1000)),
        "type": "2",
        "closeAvgPx": "99",
    }
    client = SimpleNamespace(
        positions_history=AsyncMock(return_value=[row]),
        algo_history=AsyncMock(side_effect=executor.OkxUnavailable("mock timeout")),
        order=AsyncMock(return_value=None),
    )
    update = AsyncMock()
    monkeypatch.setattr(executor, "_update", update)
    trader = executor.DemoTrader(None)
    now = stamp + timedelta(minutes=5)
    db = AsyncMock()
    assert await trader._close_from_history(db, client, trade, now)
    closed = update.call_args.kwargs
    assert closed["status"] == "closed"
    assert closed["exit_reason"] == "sl"
    assert closed["trigger_checked_at"] is None

    db.fetch.return_value = [{**trade, **closed}]
    client.positions_history.return_value = [
        {
            **row,
            "uTime": str(int((stamp - timedelta(minutes=10)).timestamp() * 1000)),
            "fundingFee": "80",
        },
        {**row, "fundingFee": "-2.917"},
    ]
    client.algo_history.side_effect = None
    client.algo_history.return_value = [
        {**row, "actualSide": "tp", "tpTriggerPx": "110", "slTriggerPx": "95"}
    ]
    await trader._backfill_triggers(db, client, now, "test-uid")
    assert update.call_args.kwargs == {
        "exit_reason": "tp",
        "trigger_kind": "tp",
        "trigger_px": Decimal(110),
        "trigger_checked_at": now,
        "funding_usdt": Decimal("-2.917"),
    }


@pytest.mark.parametrize("actual_side", ["tp", "sl"])
def test_algo_falls_back_when_history_and_entry_ids_differ(actual_side):
    stamp = datetime(2026, 12, 10, 8, tzinfo=UTC)
    trade = {"symbol": "TEST", "tp_px": Decimal("0.1350"), "sl_px": Decimal("0.1100")}
    order = {
        "ordId": "entry-order",
        "attachAlgoOrds": [{"attachAlgoId": "4174735565010071554"}],
    }
    row = {
        "instId": "TEST",
        "actualSide": actual_side,
        "algoId": "4174735565010071560",
        "algoClOrdId": "",
        "attachAlgoClOrdId": None,
        "ordId": "close-order",
        "uTime": str(int(stamp.timestamp() * 1000)),
        "tpTriggerPx": "0.135",
        "slTriggerPx": "0.11",
    }
    assert _matching_algo(trade, [row], order, stamp) == row
    assert _matching_algo(trade, [row], order, stamp + timedelta(minutes=3)) is None
    assert _matching_algo(trade, [{**row, "slTriggerPx": "0.1"}], order, stamp) is None


async def test_demo_trader_cannot_use_a_saved_live_key(tmp_path, monkeypatch):
    from backend.config.key_store import KeyStore
    from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
    from backend.trading import executor

    key_store = KeyStore(tmp_path)
    store = ExchangeKeyStore(key_store)
    store.save(
        "okx",
        "live",
        SavedExchangeKeys(
            keys={
                "api_key": "fixture-live",
                "secret_key": "fixture-secret",
                "passphrase": "fixture-pass",
            },
            perm="read_only",
            ip="162.35.36.135",
            saved_at=datetime.now(UTC),
        ),
    )
    loads = []
    original_load = ExchangeKeyStore.load

    def load(self, exchange, env):
        loads.append((exchange, env))
        return original_load(self, exchange, env)

    def unexpected(*args):
        pytest.fail("Demo trader created a client with only live keys saved")

    monkeypatch.setattr(ExchangeKeyStore, "load", load)
    monkeypatch.setattr(executor, "create_okx_client", unexpected)
    db = SimpleNamespace(
        execute=AsyncMock(),
        fetchrow=AsyncMock(return_value={"enabled": True}),
        fetch=AsyncMock(return_value=[]),
        fetchval=AsyncMock(return_value=True),
    )

    @asynccontextmanager
    async def acquire():
        yield db

    trader = executor.DemoTrader(SimpleNamespace(ai_store=lambda: key_store))
    pool = SimpleNamespace(acquire=acquire)
    await trader.tick(pool, env="live", hour=datetime.now(UTC))
    assert loads == []
    await trader.tick(pool, hour=datetime.now(UTC))
    assert loads == [("okx", "demo")]
    assert trader.credentials is None


async def test_demo_bot_reconciles_ambiguous_placement_without_retry(monkeypatch):
    from backend.trading import executor

    stamp = datetime.now(UTC)
    symbol = "SOL-USDT-SWAP"
    client = SimpleNamespace(
        instruments=AsyncMock(
            return_value=[
                {
                    "instId": symbol,
                    "state": "live",
                    "ctVal": "1",
                    "lotSz": "0.1",
                    "minSz": "0.1",
                    "tickSz": "0.1",
                }
            ]
        ),
        ticker=AsyncMock(return_value={"last": "100"}),
        balance=AsyncMock(return_value={"avail_usdt": "1000"}),
        positions=AsyncMock(return_value=[]),
        account_config=AsyncMock(return_value={"pos_mode": "net_mode"}),
        set_leverage=AsyncMock(),
        place_order=AsyncMock(
            side_effect=executor.OkxUnavailable("Endpoint timeout", code="50004")
        ),
        order=AsyncMock(
            return_value={
                "state": "filled",
                "avgPx": "100",
                "fillTime": str(int(stamp.timestamp() * 1000)),
            }
        ),
    )
    update = AsyncMock()
    monkeypatch.setattr(executor, "_update", update)
    trader = executor.DemoTrader(None)
    db = object()
    with pytest.raises(executor.OkxUnavailable):
        await trader._submit(
            db, client, {"pct": Decimal("0.1")}, 1, symbol, "long", "spid", stamp
        )
    assert not any(
        call.kwargs.get("status") == "failed" for call in update.await_args_list
    )
    await trader.reconcile(
        db,
        client,
        [{"id": 1, "symbol": symbol, "cl_ord_id": "spid", "opened_at": None}],
        [],
        stamp + timedelta(minutes=1),
    )
    client.place_order.assert_awaited_once()
    client.order.assert_awaited_once_with(symbol, "spid")
    assert update.await_args.kwargs["status"] == "open"

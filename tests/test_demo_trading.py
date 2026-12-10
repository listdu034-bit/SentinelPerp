"""Pure demo trading rules and scheduler failure isolation."""

import hashlib
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from backend.features import runtime as runtime_module
from backend.trading.executor import client_order_id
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
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = object()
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
    assert not runtime.running

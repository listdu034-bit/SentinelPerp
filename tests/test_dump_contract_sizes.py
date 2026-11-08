"""No HTTP: real CCXT parsing and the real discovery filter, mocked endpoint."""

from unittest.mock import AsyncMock, patch

import ccxt.async_support as ccxt

from backend.config.settings import Settings
from scripts.dump_contract_sizes import dump_contract_sizes


async def test_dump_one_request_filter_and_contract_size(tmp_path):
    exchange = ccxt.okx()

    def instrument(name, **extra):
        return {
            "instId": name,
            "instType": "SWAP",
            "uly": name.removesuffix("-SWAP"),
            "settleCcy": "USDT",
            "ctType": "linear",
            "ctVal": "0.01",
            "ctMult": "1",
            "state": "live",
            "instCategory": "1",
            "tickSz": "0.1",
            "lotSz": "1",
            "minSz": "1",
            **extra,
        }

    endpoint = AsyncMock(
        return_value={
            "code": "0",
            "data": [
                instrument("BTC-USDT-SWAP"),
                instrument("ETH-USDT-SWAP", state="suspend"),
                instrument("BAD-USDT-SWAP", instCategory="2"),
                instrument("INVERSE-USDT-SWAP", ctType="inverse", settleCcy="INVERSE"),
            ],
        }
    )
    exchange.publicGetPublicInstruments = endpoint
    exchange.fetch = AsyncMock(side_effect=AssertionError("No other HTTP allowed"))
    exchange.close = AsyncMock()
    with patch(
        "backend.collector.instrument_discovery.ccxt.okx", return_value=exchange
    ):
        result = await dump_contract_sizes(
            tmp_path / "sizes.json", Settings(_env_file=None)
        )
    assert result == {"BTC-USDT-SWAP": 0.01}
    endpoint.assert_awaited_once_with({"instType": "SWAP"})
    exchange.fetch.assert_not_awaited()
    exchange.close.assert_awaited_once()

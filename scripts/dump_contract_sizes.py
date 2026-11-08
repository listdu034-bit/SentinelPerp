"""Operator-only export: exactly one public SWAP instruments request."""

import argparse
import asyncio
import json
from pathlib import Path

from backend.collector.instrument_discovery import InstrumentDiscovery
from backend.config.settings import Settings


async def dump_contract_sizes(output, settings=None):
    discovery = InstrumentDiscovery(settings or Settings(), None)
    exchange = discovery.exchange

    async def swap_markets(reload=False):
        # load_markets normally fetches currencies and multiple instrument types.
        # Replace only its loader; reuse Discovery's filter and CCXT's parser.
        response = await exchange.publicGetPublicInstruments({"instType": "SWAP"})
        if response.get("code") != "0":
            raise RuntimeError("Public instruments request failed")
        exchange.set_markets(exchange.parse_markets(response["data"]))
        return exchange.markets

    exchange.load_markets = swap_markets
    try:
        symbols = await discovery.discover_instruments()
        catalog = {
            m["id"]: float(m["contractSize"])
            for m in exchange.markets.values()
            if m["id"] in symbols and m.get("contractSize")
        }
        if not catalog:
            raise RuntimeError("No eligible instruments; refusing an empty export")
        output.write_text(json.dumps(catalog, indent=2, sort_keys=True) + "\n")
        return catalog
    finally:
        await discovery.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    await dump_contract_sizes(args.output)


if __name__ == "__main__":
    asyncio.run(main())

"""Real 15ms-per-turn blocking regression; no production or exchange sockets."""

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType
from unittest.mock import AsyncMock, patch

from backend.collector import book_rest
from backend.collector.diagnostics import BOOK_REQUEST
from backend.collector.rest import RestClient

ROOT = Path(__file__).parents[1]


class BusyLoop:
    def __init__(self):
        self.running = False
        self.handle = None
        self.count = 0

    def start(self):
        self.running = True
        loop = asyncio.get_running_loop()

        def callback():
            if self.running:
                time.sleep(0.015)
                self.count += 1
                self.handle = loop.call_soon(callback)

        self.handle = loop.call_soon(callback)

    def stop(self):
        self.running = False
        if self.handle is not None:
            self.handle.cancel()


def revision_module(revision):
    # Both modules must come from the baseline: importing the new race helper
    # into the old dispatcher would not reproduce the deployed regression.
    helper = ModuleType("busy_legacy_hedge")
    module = ModuleType("busy_legacy_book")
    for target, path in ((helper, "book_hedge.py"), (module, "book_rest.py")):
        sys.modules[target.__name__] = target
        source = subprocess.check_output(
            ["git", "show", f"{revision}:backend/collector/{path}"], cwd=ROOT, text=True
        )
        exec(compile(source, f"{revision}:{path}", "exec"), target.__dict__)
    module.BookHedges = helper.BookHedges
    return module


async def busy_sweep(module, enabled, *, lead_seconds=40, hot_lead=4):
    symbols = {
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
        *{f"BUSY{i:03}-USDT-SWAP" for i in range(287)},
    }
    pacer = module.BookPacer()
    original = RestClient("https://invalid.local", pacer)
    hedge = RestClient("https://invalid.local", pacer)
    starts = []

    async def read(address):
        stamp = time.time()
        starts.append(stamp)
        await asyncio.sleep(0.2)
        BOOK_REQUEST.get().headers()
        return json.dumps(
            {
                "code": "0",
                "data": [
                    {
                        "ts": str(int((stamp - 0.01) * 1000)),
                        "bids": [["99", "1"]],
                        "asks": [["101", "1"]],
                    }
                ],
            }
        )

    original.http.read = hedge.http.read = read
    publish = AsyncMock()
    owner = module.BookRestSampler(
        original, lambda: symbols, publish, hedge_rest=hedge, hedge_enabled=enabled
    )
    busy = BusyLoop()
    # A continuously blocking loop slows even the disabled baseline. Use an
    # explicit window where that baseline completes; production constants stay
    # at 24s/2.5s. Both compared paths use exactly the same 40s/4s window.
    close = time.time() + lead_seconds
    start = time.monotonic()
    try:
        with patch.object(module, "HOT_LEAD_SECONDS", hot_lead):
            busy.start()
            await owner.sweep(close)
        return dict(
            enabled=enabled,
            starts=len(starts),
            rows=publish.await_count,
            sweep_seconds=time.monotonic() - start,
            loop_blocks=busy.count,
            hedge_starts=owner.status()["hedges"]["books"]["started"],
            all_starts_preclose=all(t < close for t in starts),
        )
    finally:
        busy.stop()
        await original.close()
        await hedge.close()


async def test_busy_loop_enabled_matches_disabled_without_dispatcher_handoff():
    revision = os.environ.get("BOOK_HEDGE_TEST_REVISION")
    module = revision_module(revision) if revision else book_rest
    results = [await busy_sweep(module, enabled) for enabled in (False, True)]
    out = ROOT / "data/book-hedge-handoff"
    out.mkdir(parents=True, exist_ok=True)
    (out / ("busy-" + (revision or "fixed") + ".json")).write_text(
        json.dumps(results, indent=2)
    )
    assert results[0]["starts"] == results[0]["rows"] == 289, results
    assert abs(results[0]["starts"] - results[1]["starts"]) <= 2, results
    assert results[1]["starts"] == results[1]["rows"] == 289, results
    assert all(r["all_starts_preclose"] for r in results)
    assert all(r["hedge_starts"] == 0 for r in results)

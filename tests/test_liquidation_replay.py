"""OKX websocket liquidation replays still store and skip quality checks."""

from decimal import Decimal
from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from cryptofeed.defines import LIQUIDATIONS
from cryptofeed.symbols import Symbols
from cryptofeed.types import Liquidation as FeedLiquidation
from pydantic import ValidationError

from backend.api.pipeline import collector_snapshot
from backend.collector.cryptofeed_wrapper import PublicOKX
from backend.config.settings import Settings
from backend.storage.models import Liquidation
from tests.test_collector import make_wrapper

RECEIPT = 1_700_000_000.0
BTC = "BTC-USDT-SWAP"


def replay_settings():
    return Settings(
        _env_file=None,
        dedup_mode="memory",
        orderbook_rest_enabled=False,
        batch_flush_seconds=0.01,
        out_of_order_tolerance_ms=2000,
    )


def feed_liquidation(symbol, timestamp, price, raw=None):
    return FeedLiquidation(
        "OKX",
        symbol,
        "sell",
        Decimal("1"),
        Decimal(price),
        None,
        "filled",
        timestamp,
        raw=raw,
    )


def detail(timestamp, price):
    return {
        "instId": BTC,
        "details": [
            {
                "side": "sell",
                "sz": "1.00",
                "bkPx": price,
                "ts": str(int(timestamp * 1000)),
            }
        ],
    }


async def opened():
    wrapper, db, _ = await make_wrapper(replay_settings())
    wrapper.symbols = {BTC}
    wrapper.quality.check = AsyncMock()
    Symbols.set("OKX", {"BTC-USDT-PERP": BTC}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[LIQUIDATIONS])

    async def callback(_kind, event, receipt):
        await wrapper.on_liquidation(event, receipt)

    feed.callback = callback
    return wrapper, db, feed


def liquidations(db):
    rows = [row for call in db.insert_batch.call_args_list for row in call.args[0]]
    return [row for row in rows if isinstance(row, Liquidation)]


async def finish(wrapper, db):
    await wrapper.close()
    await db.close()


def test_liquidation_replay_seconds_defaults_to_ten_minutes():
    assert Settings(_env_file=None).liquidation_replay_seconds == 600
    with pytest.raises(ValidationError):
        Settings(_env_file=None, liquidation_replay_seconds=0)


async def test_old_ws_liquidation_is_stored_and_not_quality_checked():
    wrapper, db, feed = await opened()
    await feed._emit_liquidations([detail(RECEIPT - 601, "100")], RECEIPT)
    original = {"transport": "ws"}
    copied = feed_liquidation(BTC, RECEIPT - 601, "99", original)
    await wrapper.on_liquidation(copied, RECEIPT)
    await wrapper.on_liquidation(
        feed_liquidation("ETH-USDT-SWAP", RECEIPT - 601, "1"), RECEIPT
    )
    boundary = feed_liquidation(BTC, RECEIPT - 600, "101")
    await wrapper.on_liquidation(boundary, RECEIPT)
    status = wrapper.connection_status()["liquidation_ws_replays"]
    await finish(wrapper, db)
    stored = liquidations(db)
    assert [row.price for row in stored] == [
        Decimal("100"),
        Decimal("99"),
        Decimal("101"),
    ]
    assert wrapper.quality.check.await_count == 1
    checked = wrapper.quality.check.await_args.args
    assert checked[0] == "liquidation"
    assert checked[1].price == Decimal("101")
    assert original == {"transport": "ws"}
    assert "replay" not in (copied.raw or {})
    assert "replay" not in (boundary.raw or {})
    assert wrapper.liquidation_replays.high_water == {BTC: RECEIPT - 600}
    assert status == {"total": 2, "last_minute": 0}


async def test_high_water_allows_same_timestamp_and_flags_beyond_tolerance():
    wrapper, db, feed = await opened()
    first = detail(RECEIPT, "100")
    same_time = detail(RECEIPT, "101")
    newer = detail(RECEIPT + 1, "102")
    # High water is RECEIPT+1; this print is 3s older, past the 2s tolerance.
    late = detail(RECEIPT - 2, "103")
    await feed._emit_liquidations([first], RECEIPT + 0.2)
    await feed._emit_liquidations([same_time], RECEIPT + 0.3)
    await feed._emit_liquidations([newer], RECEIPT + 1.2)
    await feed._emit_liquidations([late], RECEIPT + 1.4)
    await finish(wrapper, db)
    stored = liquidations(db)
    assert [row.price for row in stored] == [
        Decimal("100"),
        Decimal("101"),
        Decimal("102"),
        Decimal("103"),
    ]
    assert wrapper.quality.check.await_count == 3
    assert wrapper.liquidation_replays.high_water[BTC] == RECEIPT + 1
    assert wrapper.liquidation_replays.total == 1


async def test_rest_backfill_does_not_move_the_ws_high_water():
    wrapper, db, feed = await opened()
    old = detail(RECEIPT - 5000, "100")
    await feed._emit_liquidations([old], RECEIPT, backfill=True)
    assert wrapper.quality.check.await_count == 0
    assert wrapper.liquidation_replays.high_water == {}
    assert wrapper.liquidation_replays.total == 0
    await feed._emit_liquidations([detail(RECEIPT - 5000, "101")], RECEIPT)
    assert wrapper.liquidation_replays.high_water == {}
    assert wrapper.liquidation_replays.total == 1
    await wrapper.on_liquidation(feed_liquidation(BTC, RECEIPT, "102"), RECEIPT + 0.1)
    assert wrapper.liquidation_replays.high_water == {BTC: RECEIPT}
    assert wrapper.quality.check.await_count == 1
    await finish(wrapper, db)
    assert [row.price for row in liquidations(db)] == [
        Decimal("100"),
        Decimal("101"),
        Decimal("102"),
    ]


async def test_replay_counter_rolls_last_minute_into_pipeline_status():
    wrapper, db, _ = await opened()
    now = time()
    await wrapper.on_liquidation(feed_liquidation(BTC, now - 1000, "100"), now - 120)
    await wrapper.on_liquidation(feed_liquidation(BTC, now - 1000, "101"), now)
    status = wrapper.connection_status()["liquidation_ws_replays"]
    await finish(wrapper, db)
    assert status == {"total": 2, "last_minute": 1}
    assert len(liquidations(db)) == 2
    snapshot = collector_snapshot({"liquidation_ws_replays": status}, -2)
    assert snapshot.liquidation_ws_replays == status
    assert collector_snapshot({}, -2).liquidation_ws_replays is None


def test_feed_connections_pass_through_pipeline_status():
    rows = [
        {
            "label": "wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/1",
            "stalled": False,
        }
    ]
    snapshot = collector_snapshot({"feed_connections": rows}, -2)
    assert snapshot.feed_connections == rows
    assert collector_snapshot({}, -2).feed_connections is None


async def test_high_water_is_pruned_when_a_symbol_leaves():
    wrapper, db, _ = await opened()
    wrapper.liquidation_replays.high_water = {BTC: 10.0, "ETH-USDT-SWAP": 11.0}
    old = SimpleNamespace(stop=MagicMock(), shutdown=AsyncMock())
    new = SimpleNamespace(start=MagicMock(), stop=MagicMock(), shutdown=AsyncMock())
    wrapper.feed = old
    wrapper._build_feed = MagicMock(return_value=new)
    wrapper.refresh_collection_modes = AsyncMock(return_value=False)
    await wrapper.setup_feeds({BTC})
    assert wrapper.liquidation_replays.high_water == {BTC: 10.0}
    assert wrapper.symbols == {BTC}
    await finish(wrapper, db)

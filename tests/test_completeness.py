"""Completeness safety rules, including canonical REST minute replacement."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend.collector.completeness import Completeness
from backend.collector.rest import RestPacer


@pytest.fixture
def repair():
    db = SimpleNamespace(
        insert_batch=AsyncMock(), transaction=MagicMock(return_value=AsyncMock())
    )
    rest = SimpleNamespace(get=AsyncMock())
    quality = SimpleNamespace(issue=AsyncMock())
    worker = Completeness(db, rest, quality, lambda: {"BTC-USDT-SWAP"})
    worker.floors.observe(
        "trades", "BTC-USDT-SWAP", datetime(1970, 1, 1, tzinfo=timezone.utc)
    )
    return worker


async def test_bulk_prices_filter_missing_index_and_basis(repair):
    ts = str(int(datetime.now(timezone.utc).timestamp() * 1000))
    repair.rest.get.side_effect = [
        [
            {"instId": "BTC-USDT-SWAP", "markPx": "102", "ts": ts},
            {"instId": "STOCK-USDT-SWAP", "markPx": "100", "ts": ts},
        ],
        [],
    ]
    await repair.poll_prices()
    assert repair.rest.get.await_count == 2
    assert repair.database.insert_batch.await_count == 1
    event = repair.database.insert_batch.call_args.args[0][0]
    assert event.index_price is None and event.time.second == 0
    assert repair.quality.issue.call_args.args[2] == "missing_index"
    repair.rest.get.side_effect = [
        [{"instId": "BTC-USDT-SWAP", "markPx": "102", "ts": ts}],
        [{"instId": "BTC-USDT", "idxPx": "100", "ts": ts}],
    ]
    await repair.poll_prices()
    assert repair.quality.issue.call_args.args[2] == "large_basis"


async def test_poll_failure_isolated(repair):
    repair.rest.get.side_effect = [RuntimeError("offline"), []]
    await repair.poll_prices()
    assert repair.counts["price_poll_failures"] == 1
    repair.database.insert_batch.assert_not_awaited()


async def test_unconfirmed_candle_ignored_and_exhausted_listing(repair):
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = str(int(minute.timestamp() * 1000))
    repair.rest.get.return_value = [[ts, "1", "1", "1", "1", "8", "999", "999", "0"]]
    assert await repair.candle_page("BTC-USDT-SWAP", [minute], 3) == minute
    repair.database.insert_batch.assert_not_awaited()
    repair.rest.get.return_value = []
    assert await repair.candle_page("BTC-USDT-SWAP", [minute], 3) is False
    assert repair.listing_floor["BTC-USDT-SWAP"][0] == minute + timedelta(minutes=1)


async def test_mismatch_preserves_minute_and_retries_bounded(repair):
    minute = datetime.now(timezone.utc) - timedelta(minutes=5)
    repair.trade_minute = AsyncMock(return_value=[])
    for _ in range(10):
        assert not await repair.repair_trade("BTC-USDT-SWAP", minute, Decimal(10))
    assert repair.trade_minute.await_count == 3
    assert repair.quality.issue.await_count == 1
    assert repair.quality.issue.call_args.args[2] == "trade_gap_unrepaired"


async def test_pacer_budget_and_priority():
    pacer = RestPacer()
    stamps = []

    async def request(priority):
        await pacer.acquire(priority)
        stamps.append((priority, asyncio.get_running_loop().time()))

    try:
        first = asyncio.create_task(request(3))
        await asyncio.sleep(0.01)
        tasks = [asyncio.create_task(request(p)) for p in [3, 3, 2, 1, 0]]
        await asyncio.gather(first, *tasks)
        assert [p for p, _ in stamps] == [3, 0, 1, 2, 3, 3]
        assert stamps[-1][1] - stamps[0][1] >= 1
    finally:
        await pacer.close()


async def test_timestamp_ties_page_by_id(repair):
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = int(minute.timestamp() * 1000)
    repair.rest.get.side_effect = [
        [{"tradeId": "2", "ts": str(ts), "sz": "1", "px": "1", "side": "buy"}],
        [{"tradeId": "1", "ts": str(ts - 1), "sz": "1", "px": "1", "side": "buy"}],
    ]
    result = await repair.trade_minute("BTC-USDT-SWAP", minute)
    assert len(result) == 1
    assert "type=1" in repair.rest.get.call_args.args[0]
    assert "after=2" in repair.rest.get.call_args.args[0]


async def test_funding_snapshot_and_duplicate_do_not_hide_delayed_updates():
    from types import SimpleNamespace

    from backend.config.settings import Settings
    from tests.test_collector import make_wrapper

    wrapper, db, redis = await make_wrapper(
        Settings(_env_file=None, dedup_mode="memory")
    )
    receipt = datetime.now(timezone.utc).timestamp()

    def observation(ts, snapshot):
        return SimpleNamespace(
            symbol="BTC-USDT-SWAP",
            timestamp=receipt + 3600,
            rate=Decimal(".0001"),
            raw={
                "ts": str(int(ts * 1000)),
                "fundingTime": str(int((receipt + 3600) * 1000)),
                "_subscription_snapshot": snapshot,
            },
        )

    try:
        await wrapper.on_funding(observation(receipt - 45, True), receipt)
        await asyncio.gather(*wrapper.writes)
        assert wrapper.quality.metrics["BTC-USDT-SWAP"].get("latency", 0) == 0
        await wrapper.on_funding(observation(receipt - 45, False), receipt + 2)
        await asyncio.gather(*wrapper.writes)
        assert wrapper.quality.metrics["BTC-USDT-SWAP"].get("latency", 0) == 0
        await wrapper.on_funding(observation(receipt - 10, False), receipt)
        await asyncio.gather(*wrapper.writes)
        assert wrapper.quality.metrics["BTC-USDT-SWAP"]["latency"] == 1
    finally:
        await wrapper.close()


async def test_pacer_cooldown_and_cancelled_waiter():
    pacer = RestPacer(interval=0.01)
    try:
        await pacer.acquire(3)
        cancelled = asyncio.create_task(pacer.acquire(3))
        await asyncio.sleep(0)
        cancelled.cancel()
        await asyncio.gather(cancelled, return_exceptions=True)
        before = asyncio.get_running_loop().time()
        pacer.backoff(0.06)
        await pacer.acquire(0)
        assert asyncio.get_running_loop().time() - before >= 0.055
    finally:
        await pacer.close()


async def test_funding_packet_snapshot_reset_and_subscription_ack():
    import json
    from unittest.mock import patch

    from backend.collector.cryptofeed_wrapper import PublicOKX

    feed = PublicOKX.__new__(PublicOKX)
    feed.subscription = {}
    conn = SimpleNamespace(subscription={}, is_open=False)
    feed._funding = AsyncMock()
    packet = json.dumps(
        {"arg": {"channel": "funding-rate"}, "data": [{"instId": "BTC-USDT-SWAP"}]}
    )
    await feed.message_handler(packet, conn, 1)
    assert feed._funding.call_args.args[0]["data"][0]["_subscription_snapshot"]
    await feed.message_handler(packet, conn, 2)
    assert not feed._funding.call_args.args[0]["data"][0]["_subscription_snapshot"]
    await feed.subscribe(conn)
    await feed.message_handler(packet, conn, 3)
    assert feed._funding.call_args.args[0]["data"][0]["_subscription_snapshot"]
    feed._funding.reset_mock()
    with patch("cryptofeed.exchanges.okx.OKX.message_handler", new=AsyncMock()) as base:
        await feed.message_handler(
            json.dumps({"event": "subscribe", "arg": {"channel": "funding-rate"}}),
            conn,
            4,
        )
        base.assert_awaited_once()
        feed._funding.assert_not_awaited()


async def test_candle_request_stops_at_existing_minute(repair):
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    repair.rest.get.return_value = [
        [
            str(int(minute.timestamp() * 1000)),
            "1",
            "1",
            "1",
            "1",
            "5",
            "999",
            "999",
            "1",
        ]
    ]
    await repair.candle_page(
        "BTC-USDT-SWAP", [minute, minute - timedelta(minutes=2)], 3
    )
    assert "limit=1" in repair.rest.get.call_args.args[0]
    assert repair.database.insert_batch.call_args.args[0][0].volume == 5


def test_captured_real_okx_volume_units_and_aggregated_ids():
    """2026-11-05 real WS rows and HTTPAsyncConn REST history, three symbols."""
    import json
    from pathlib import Path

    evidence = Path(__file__).parent / "fixtures/okx_trade_comparison.json"
    samples = json.loads(evidence.read_text())
    complete = [row for row in samples if row["ws_candle"] is not None]
    assert len(complete) == 3
    for row in complete:
        volume = Decimal(row["rest_candle"][5])
        assert Decimal(row["ws_candle"][5]) == volume
        assert Decimal(row["ws_volume"]) == Decimal(row["rest_volume"]) == volume
        assert row["rest_rows"] > row["ws_rows"]
        assert row["shared_different_size"] > 0

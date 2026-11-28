"""Offline coverage of OKX frame routing and trade row serialization."""

import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from operator import attrgetter
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from cryptofeed.exceptions import UnsupportedSymbol
from cryptofeed.exchanges import OKX
from cryptofeed.symbols import Symbols
from pydantic import ValidationError

from backend.api.pipeline import collector_snapshot
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
RECEIPT = NOW.timestamp() + 0.125
SWAPS = ("BTC-USDT-SWAP", "ETH-USDT-SWAP", "1000PEPE-USDT-SWAP", "X-USDT-SWAP")
REFERENCE = SWAPS[0]
SPOT = "BTC-USDT"


def frame(row, *, channel="trades"):
    return json.dumps(
        {
            "arg": {"channel": channel, "instId": row.get("instId")},
            "data": [row],
        },
        separators=(",", ":"),
    )


def trade_row(**overrides):
    return {
        "instId": SWAPS[1],
        "tradeId": "9223372036854775808123",
        "px": "123456789012345678901234567890.01234567890123456789",
        "sz": "0.000000000000000000000000000000000000000000000012345",
        "side": "buy",
        "ts": str(round(NOW.timestamp() * 1000)),
        **overrides,
    }


@pytest.fixture
def route(monkeypatch):
    # Seed cryptofeed with the normalized IDs its OKX parser actually produces.
    instruments = [
        dict(instType="SWAP", instId=symbol, tickSz="0.01") for symbol in SWAPS
    ] + [
        dict(
            instType="SPOT", instId=SPOT, baseCcy="BTC", quoteCcy="USDT", tickSz="0.01"
        )
    ]
    mapping, info = OKX._parse_symbol_data([{"data": instruments}])
    monkeypatch.setattr(Symbols, "data", {})
    Symbols.set("OKX", mapping, info)

    def build(fast_path):
        settings = Settings(
            _env_file=None,
            trade_ingest_mode="batch",
            trade_fast_path=fast_path,
            dedup_mode="memory",
        )
        database = SimpleNamespace(
            enqueue_trade=AsyncMock(),
            uncommitted_trade_rows=0,
            post_commit_queue_rows=0,
        )
        redis = SimpleNamespace()
        quality = QualityMonitor(settings, database, redis)
        quality.set_collection_modes(
            [dict(symbol=REFERENCE, valid_from=NOW, valid_to=None)], NOW
        )
        quality.check = AsyncMock(wraps=quality.check)
        quality.issue = AsyncMock()
        owner = CryptofeedWrapper(
            settings, database, redis, DeduplicationEngine(settings), quality
        )
        owner.reference_symbols = {REFERENCE}
        owner.rest = object()
        feed = owner._build_feed(set(SWAPS))
        owner.rest = None
        return owner, feed

    return build


async def test_raw_trade_corpus_matches_batch_callback_route(route):
    corpus = []
    for i in range(32):
        row = trade_row(
            instId=SWAPS[i % len(SWAPS)],
            tradeId=str(10**24 + i),
            side="buy" if i % 2 else "sell",
            ts=str(round(NOW.timestamp() * 1000) + i),
        )
        if i % 3:
            row["count"] = "1" if i % 3 == 1 else "3"
        corpus.append(frame(row))
    corpus += [corpus[0], corpus[1]]  # Exercise recent hits.

    legacy, legacy_feed = route(False)
    fast, fast_feed = route(True)
    for i, msg in enumerate(corpus):
        # Exercise latency/staleness and gap issue parity too.
        receipt = RECEIPT + (35 if i == 1 else 0) + i / 1000
        await legacy_feed.message_handler(msg, None, receipt)
        await fast_feed.message_handler(msg, None, receipt)

    old_rows = [call.args[0] for call in legacy.database.enqueue_trade.await_args_list]
    new_rows = [call.args[0] for call in fast.database.enqueue_trade.await_args_list]
    assert len(old_rows) == len(new_rows) == 32
    assert [row.symbol for row in new_rows] == list(SWAPS) * 8
    for old, new in zip(old_rows, new_rows, strict=True):
        assert type(old) is type(new) is Trade
        assert old.model_dump() == new.model_dump()
        assert old.price.as_tuple() == new.price.as_tuple()
        assert old.quantity.as_tuple() == new.quantity.as_tuple()
    assert fast.quality.check.await_args_list == legacy.quality.check.await_args_list
    assert fast.quality.issue.await_args_list == legacy.quality.issue.await_args_list
    assert fast.quality.issue.await_count
    assert fast.quality.metrics == legacy.quality.metrics
    assert fast.quality.metrics[REFERENCE]["received"] == 0
    assert fast.trade_dedup.status(0) == legacy.trade_dedup.status(0)
    assert fast.trade_dedup.status(0)["recent_hits"] == 2
    assert fast.dedup.statistics() == legacy.dedup.statistics()
    assert (
        fast.last_message
        == legacy.last_message
        == {"trade": RECEIPT + (len(corpus) - 1) / 1000}
    )


@pytest.mark.parametrize(
    "field,value,legacy_error",
    [
        *(
            (field, value, None)
            for field in ("px", "sz")
            for value in ("0", "-1", "NaN", "inf")
        ),
        ("tradeId", "", None),
        ("tradeId", None, KeyError),
        ("count", 0, None),
        ("count", -1, None),
        ("instId", SPOT, None),
        ("instId", "UNKNOWN-USDT-SWAP", UnsupportedSymbol),
        ("ts", None, KeyError),
    ],
)
async def test_invalid_trade_reports_validation_or_fails_before_legacy_callback(
    route, field, value, legacy_error
):
    row = trade_row()
    if value is None:
        del row[field]
    else:
        row[field] = value
    msg = frame(row)
    for enabled in (False, True):
        owner, feed = route(enabled)
        if not enabled and legacy_error:
            with pytest.raises(legacy_error):
                await feed.message_handler(msg, None, RECEIPT)
            assert owner.last_message == {}
            owner.quality.issue.assert_not_awaited()
        else:
            await feed.message_handler(msg, None, RECEIPT)
            owner.quality.issue.assert_awaited_once()
            kind, symbol, issue, details = owner.quality.issue.await_args.args
            assert (kind, symbol, issue) == ("trade", row["instId"], "validation")
            assert details["error"]
            assert owner.last_message == {"trade": RECEIPT}
        owner.quality.check.assert_not_awaited()
        owner.database.enqueue_trade.assert_not_awaited()
        assert owner.dedup.statistics()["received"] == 0


@pytest.mark.parametrize("overrides", [{"side": "x"}, {"px": 0.125}])
async def test_fast_trade_fails_closed_on_legacy_coercions(route, overrides):
    msg = frame(trade_row(**overrides))
    legacy, legacy_feed = route(False)
    fast, fast_feed = route(True)
    await legacy_feed.message_handler(msg, None, RECEIPT)
    await fast_feed.message_handler(msg, None, RECEIPT)
    legacy.database.enqueue_trade.assert_awaited_once()
    event = legacy.database.enqueue_trade.await_args.args[0]
    if "side" in overrides:
        assert event.side == "sell"
    else:
        assert event.price == Decimal("0.125")
    legacy.quality.issue.assert_not_awaited()
    fast.database.enqueue_trade.assert_not_awaited()
    fast.quality.issue.assert_awaited_once()
    assert fast.quality.issue.await_args.args[:3] == ("trade", SWAPS[1], "validation")


@pytest.mark.parametrize(
    "msg",
    [
        '{"event":"subscribe","arg":{"channel":"trades","instId":"ETH-USDT-SWAP"}}',
        '{"event":"error","arg":{"channel":"trades"},"data":[],"code":"60012"}',
        '{"arg":{"channel":"trades"},"data":{}}',
        '{"arg":{"channel":"trades"},"data":[null]}',
        '{"arg":{"channel":"trades"},"data":[',
        frame(trade_row(), channel="trades-all"),
    ],
)
async def test_fast_handler_defers_other_or_malformed_frames(route, monkeypatch, msg):
    owner, feed = route(True)
    parent_handler = AsyncMock()
    monkeypatch.setattr(OKX, "message_handler", parent_handler)
    await feed.message_handler(msg, None, RECEIPT)
    parent_handler.assert_awaited_once_with(msg, None, RECEIPT)
    owner.database.enqueue_trade.assert_not_awaited()
    assert owner.last_message == {}


@pytest.mark.parametrize("enabled", [False, True])
async def test_pipeline_status_includes_ingest_mode_and_fast_path(route, enabled):
    owner, _ = route(enabled)
    status = collector_snapshot(owner.connection_status(), 120000)
    assert status.trade_ingest_mode == "batch"
    assert status.trade_fast_path is enabled


def test_fast_path_requires_batch(monkeypatch):
    monkeypatch.setenv("TRADE_FAST_PATH", "true")
    monkeypatch.setenv("TRADE_INGEST_MODE", "legacy")
    with pytest.raises(ValidationError, match="requires TRADE_INGEST_MODE=batch"):
        Settings(_env_file=None)
    monkeypatch.setenv("TRADE_INGEST_MODE", "batch")
    assert Settings(_env_file=None).trade_fast_path is True


async def test_trade_insert_parameters_match_generic_serialization(monkeypatch):
    client = TimescaleClient(Settings(_env_file=None))
    connection = SimpleNamespace(execute=AsyncMock(), fetch=AsyncMock(return_value=[]))

    @asynccontextmanager
    async def transaction():
        yield connection

    monkeypatch.setattr(client, "transaction", transaction)
    rows = [
        Trade(
            time=NOW,
            receipt_timestamp=datetime.fromtimestamp(RECEIPT, timezone.utc),
            symbol=symbol,
            trade_id=str(i + 1),
            trade_count=i + 1,
            price=Decimal("12345678901234567890.123456789"),
            quantity=Decimal("0.000000000123456789"),
            side=side,
        )
        for i, (symbol, side) in enumerate(zip(SWAPS[:2], ("buy", "sell"), strict=True))
    ]
    trade_values = attrgetter(*Trade.model_fields)
    assert trade_values(rows[0]) == tuple(rows[0].model_dump().values())
    expected = [value for row in rows for value in tuple(row.model_dump().values())]
    await client.insert_batch(rows)
    _, *actual = connection.fetch.await_args_list[1].args
    assert actual == expected
    assert list(map(type, actual)) == list(map(type, expected))

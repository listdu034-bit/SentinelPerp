"""candles_only is a second stored mode. Trades stay off for every mode."""

import importlib.util
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from test_m2 import NOW, SYMBOL
from test_reference_symbols import ModesDB

from backend.collector import cryptofeed_wrapper as feeds
from backend.collector.completeness import Completeness
from backend.collector.long_short import LongShortCollector
from backend.collector.mark_index_candles import (
    MarkIndexCandleCollector,
    candles_only_slots,
)
from backend.collector.quality_monitor import QualityMonitor
from backend.features.integrity import CHECKS
from backend.storage.collection_modes import (
    active_symbols,
    candles_only,
    mode_at,
    reference,
    switch,
)
from backend.storage.models import LongShortRatio

ETH = "ETH-USDT-SWAP"


def _intervals():
    start = NOW.replace(second=0, microsecond=0)
    return start, [
        dict(
            symbol=SYMBOL,
            mode="reference",
            valid_from=start,
            valid_to=start + timedelta(minutes=2),
        ),
        dict(
            symbol=SYMBOL,
            mode="candles_only",
            valid_from=start + timedelta(minutes=2),
            valid_to=None,
        ),
        dict(
            symbol=ETH,
            mode="reference",
            valid_from=start,
            valid_to=None,
        ),
    ]


def test_mode_at_reference_and_candles_only_over_mixed_intervals():
    start, rows = _intervals()
    before = start - timedelta(minutes=1)
    boundary = start + timedelta(minutes=2)
    assert mode_at(rows, SYMBOL, before) is None
    assert not reference(rows, SYMBOL, before)
    assert not candles_only(rows, SYMBOL, before)
    assert mode_at(rows, SYMBOL, start) == "reference"
    assert reference(rows, SYMBOL, start) and not candles_only(rows, SYMBOL, start)
    assert mode_at(rows, SYMBOL, boundary) == "candles_only"
    assert reference(rows, SYMBOL, boundary) and candles_only(rows, SYMBOL, boundary)
    bare = [dict(symbol=SYMBOL, valid_from=start, valid_to=None)]
    assert reference(bare, SYMBOL, start)
    assert not candles_only(bare, SYMBOL, start)


def test_active_symbols_lead_opens_early_and_resume_waits_for_valid_to():
    start, rows = _intervals()
    lead_at = start + timedelta(minutes=1)
    opened = {row["symbol"] for row in active_symbols(rows, lead_at)}
    assert opened == {SYMBOL, ETH}
    only = active_symbols(rows, lead_at, mode="candles_only")
    assert [row["symbol"] for row in only] == [SYMBOL]
    resumed = start + timedelta(minutes=2)
    still_reference = active_symbols(rows, resumed, mode="reference")
    assert [row["symbol"] for row in still_reference] == [ETH]
    resumed_candles = active_symbols(rows, resumed, mode="candles_only")
    assert [row["symbol"] for row in resumed_candles] == [SYMBOL]


async def test_switch_reference_candles_only_reference_keeps_history():
    db = ModesDB()
    first = await switch(db, SYMBOL, "reference", "context", NOW)
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, SYMBOL, "candles_only", None, NOW)
    later = NOW + timedelta(minutes=5)
    narrowed = await switch(db, SYMBOL, "candles_only", "candles", later)
    assert narrowed["changed"]
    assert db.rows[0]["valid_to"] == narrowed["effective_minute"]
    assert db.rows[0]["mode"] == "reference"
    assert db.rows[1]["mode"] == "candles_only"
    assert db.rows[1]["valid_from"] == narrowed["effective_minute"]
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, SYMBOL, "reference", None, later)
    restored = await switch(db, SYMBOL, "reference", None, later + timedelta(minutes=5))
    assert db.rows[1]["valid_to"] == restored["effective_minute"]
    assert db.rows[2]["mode"] == "reference"
    assert db.rows[2]["valid_from"] == restored["effective_minute"]
    same = await switch(db, SYMBOL, "reference", None, later + timedelta(minutes=5))
    assert not same["changed"] and len(db.rows) == 3
    minute = first["effective_minute"]
    assert mode_at(db.rows, SYMBOL, minute) == "reference"
    assert mode_at(db.rows, SYMBOL, narrowed["effective_minute"]) == "candles_only"
    assert reference(db.rows, SYMBOL, narrowed["effective_minute"])
    assert not candles_only(db.rows, SYMBOL, minute)


async def test_switch_full_candles_only_full_and_rejects_unknown_modes():
    db = ModesDB()
    opened = await switch(db, ETH, "candles_only", None, NOW)
    assert opened["changed"] and db.rows[0]["mode"] == "candles_only"
    assert not (await switch(db, ETH, "candles_only", None, NOW))["changed"]
    with pytest.raises(ValueError, match="unknown collection mode"):
        await switch(db, ETH, "excluded", None, NOW)
    closed = await switch(db, ETH, "full", None, NOW + timedelta(minutes=5))
    assert db.rows[0]["valid_to"] == closed["effective_minute"]
    assert mode_at(db.rows, ETH, closed["effective_minute"]) is None
    assert not reference(db.rows, ETH, closed["effective_minute"])


def test_candles_only_migration_follows_collection_modes_and_skips_init_db():
    init = Path("scripts/init_db.sql").read_text()
    assert "collection_modes" not in init
    migration = Path("scripts/migrate_candles_only_mode.sql").read_text()
    rollback = Path("scripts/rollback_candles_only_mode.sql").read_text()
    assert "lock_timeout = '2s'" in migration
    assert "candles_only" in migration and "CREATE TABLE" not in migration
    assert "INSERT" not in migration
    assert "candles_only" in rollback and "DROP TABLE" not in rollback
    bootstrap = Path("ci/backend.sh").read_text()
    ordered = bootstrap.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert ordered.index("migrate_candles_only_mode") == (
        ordered.index("migrate_collection_modes") + 1
    )


def _load_setter():
    spec = importlib.util.spec_from_file_location(
        "set_collection_mode", Path("scripts/set_collection_mode.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Connection:
    def __init__(self):
        self.db = ModesDB()
        self.depth = 0
        self.outcome = None

    @asynccontextmanager
    async def transaction(self):
        self.depth += 1
        try:
            yield self
        except Exception:
            if self.depth == 1:
                self.outcome = "rollback"
            self.depth -= 1
            raise
        else:
            if self.depth == 1:
                self.outcome = "commit"
            self.depth -= 1

    async def fetch(self, query, *args):
        return await self.db.fetch(query, *args)

    async def execute(self, query, *args):
        return await self.db.execute(query, *args)


def test_set_collection_mode_import_does_not_connect(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    module = _load_setter()
    assert module.asyncio.run(module.main(["not-a-symbol", "candles_only"])) == 1


async def test_set_collection_mode_dry_run_rolls_back_and_apply_commits():
    module = _load_setter()
    dry = _Connection()
    assert await module.apply_switch(dry, SYMBOL, "candles_only", None, False) == 0
    assert dry.outcome == "rollback"
    applied = _Connection()
    assert await module.apply_switch(applied, SYMBOL, "reference", None, True) == 0
    assert applied.outcome == "commit"
    assert applied.db.rows[0]["mode"] == "reference"
    with pytest.raises(ValueError, match="待生效"):
        await module.apply_switch(applied, SYMBOL, "candles_only", None, True)
    assert applied.outcome == "rollback"


def test_feed_channels_keep_only_candles_for_candles_only_symbols(monkeypatch):
    factory = Mock()
    mapping = {
        "BTC-USDT-PERP": "BTC-USDT-SWAP",
        "ETH-USDT-PERP": "ETH-USDT-SWAP",
        "ALT-USDT-PERP": "ALT-USDT-SWAP",
    }
    factory.symbol_mapping.return_value = mapping
    monkeypatch.setattr(feeds, "PublicOKX", factory)
    owner = object.__new__(feeds.CryptofeedWrapper)
    owner.rest = None
    owner.reference_symbols = {"BTC-USDT-SWAP", "ETH-USDT-SWAP"}
    owner.candles_only_symbols = {"ETH-USDT-SWAP"}
    owner.settings = SimpleNamespace(
        orderbook_rest_enabled=False,
        book_sampler_process="inline",
        orderbook_depth=10,
        feed_timeout_seconds=30,
    )
    owner._build_feed(set(mapping.values()))
    subscriptions = factory.call_args.kwargs["subscription"]
    assert subscriptions[feeds.TRADES] == ["ALT-USDT-PERP"]
    assert set(subscriptions[feeds.CANDLES]) == set(mapping)
    for channel in (
        feeds.OPEN_INTEREST,
        feeds.FUNDING,
        feeds.LIQUIDATIONS,
        feeds.L2_BOOK,
    ):
        assert set(subscriptions[channel]) == {"BTC-USDT-PERP", "ALT-USDT-PERP"}
    owner.trade_only = True
    owner._build_feed(set(mapping.values()))
    trade_only = factory.call_args.kwargs["subscription"]
    assert list(trade_only) == [feeds.TRADES]
    assert trade_only[feeds.TRADES] == ["ALT-USDT-PERP"]


def _mode_owner(rows, **attrs):
    owner = object.__new__(feeds.CryptofeedWrapper)
    database = ModesDB()
    database.rows = rows
    owner.database = database
    owner.quality = SimpleNamespace()
    owner.completeness = SimpleNamespace()
    owner.reference_symbols = set()
    owner.subscribed_reference_symbols = set()
    owner.setup_feeds = AsyncMock()
    for key, value in attrs.items():
        setattr(owner, key, value)
    return owner


async def test_candles_only_rebuilds_the_main_feed_until_switch_applies():
    row = dict(symbol=SYMBOL, mode="candles_only", valid_from=NOW, valid_to=None)
    owner = _mode_owner([row], collects_trades=False, trade_only=False)
    await owner.poll_collection_modes()
    await owner.poll_collection_modes()
    assert owner.setup_feeds.await_count == 2
    owner.subscribed_reference_symbols = set(owner.reference_symbols)
    owner.subscribed_candles_only_symbols = set(owner.candles_only_symbols)
    await owner.poll_collection_modes()
    assert owner.setup_feeds.await_count == 2


async def test_trade_shard_keeps_its_feed_when_the_mode_flips():
    row = dict(symbol=SYMBOL, mode="candles_only", valid_from=NOW, valid_to=None)
    owner = _mode_owner([row], collects_trades=True, trade_only=True)
    owner.reference_symbols = {SYMBOL}
    owner.subscribed_reference_symbols = {SYMBOL}
    await owner.poll_collection_modes()
    row["mode"] = "reference"
    await owner.poll_collection_modes()
    owner.setup_feeds.assert_not_awaited()


async def test_separate_trade_process_does_not_rebuild_for_reference_only():
    row = dict(symbol=SYMBOL, mode="reference", valid_from=NOW, valid_to=None)
    owner = _mode_owner([row], collects_trades=False, trade_only=False)
    await owner.poll_collection_modes()
    owner.setup_feeds.assert_not_awaited()
    assert owner.subscribed_reference_symbols == {SYMBOL}
    assert owner.candles_only_symbols == set()


class _GapDB:
    def __init__(self):
        self.queries = []

    async def wait_for_background(self):
        return None

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def fetch(self, sql, *args):
        self.queries.append(sql)
        return []


async def test_mark_index_and_long_short_skip_candles_only_history(monkeypatch):
    start = NOW.replace(second=0, microsecond=0)
    end = start + timedelta(minutes=10)
    modes = [
        dict(
            symbol=SYMBOL,
            mode="candles_only",
            valid_from=start,
            valid_to=start + timedelta(minutes=4),
        )
    ]
    assert candles_only_slots(modes, SYMBOL, start, end) == 4
    assert candles_only_slots(modes, SYMBOL, end, end + timedelta(minutes=10)) == 0
    database = _GapDB()
    collector = MarkIndexCandleCollector(
        database, {}, lambda: {SYMBOL}, modes=lambda: modes
    )
    await collector.gaps(start, end)
    assert len(database.queries) == 2
    assert all(
        "collection_modes cm" in sql and "candles_only" in sql
        for sql in database.queries
    )
    assert "cm.valid_from<=m" in database.queries[1]
    monkeypatch.setattr("backend.collector.long_short.invalidate", AsyncMock())
    ratios = LongShortCollector(
        SimpleNamespace(), None, lambda: {SYMBOL}, lambda: modes
    )
    event = LongShortRatio(
        time=start,
        symbol=SYMBOL,
        metric="all_accounts",
        ratio=1,
        receipt_timestamp=start,
    )
    await ratios.persist([event])
    kept = LongShortRatio(
        time=end,
        symbol=SYMBOL,
        metric="all_accounts",
        ratio=1,
        receipt_timestamp=end,
    )
    entered = False

    class Recording:
        @asynccontextmanager
        async def transaction(self):
            nonlocal entered
            entered = True
            yield self

        async def fetch(self, *args):
            return []

    ratios.database = Recording()
    await ratios.persist([kept])
    assert entered


def _quality():
    settings = SimpleNamespace(
        trade_max_latency_ms=1,
        out_of_order_tolerance_ms=10**9,
        trade_stale_seconds=10**9,
        trade_id_gap_detection=False,
        orderbook_rest_enabled=True,
        quality_issue_min_interval_seconds=0,
        quality_cache_seconds=3600,
    )
    monitor = QualityMonitor(settings, SimpleNamespace(), SimpleNamespace())
    monitor.issue = AsyncMock()
    return monitor


async def test_quality_ignores_sources_candles_only_does_not_collect():
    monitor = _quality()
    start = NOW.replace(second=0, microsecond=0)
    monitor.set_collection_modes(
        [
            dict(
                symbol=SYMBOL,
                mode="candles_only",
                valid_from=start,
                valid_to=None,
            )
        ],
        start,
    )
    event = SimpleNamespace(
        symbol=SYMBOL,
        time=start,
        receipt_timestamp=start + timedelta(seconds=30),
        book_timestamp=None,
    )
    await monitor.check("orderbook", event)
    await monitor.check("funding", event)
    await monitor.check("liquidation", event)
    await monitor.check("mark_index", event)
    monitor.issue.assert_not_awaited()
    monitor.last_received[("orderbook", SYMBOL)] = start.timestamp() - 600
    await monitor.check_silence(start.timestamp())
    monitor.issue.assert_not_awaited()
    candle = SimpleNamespace(
        symbol=SYMBOL,
        time=start,
        receipt_timestamp=start,
        book_timestamp=None,
    )
    await monitor.check("candle", candle)
    monitor.issue.assert_not_awaited()
    assert monitor.metrics[SYMBOL]["received"] == 1
    monitor.set_collection_modes([], start + timedelta(minutes=1))
    assert ("orderbook", SYMBOL) not in monitor.last_received
    assert SYMBOL not in monitor.candles_only_now


async def test_quality_still_checks_the_reference_minute_before_candles_only():
    monitor = _quality()
    start = NOW.replace(second=0, microsecond=0)
    boundary = start + timedelta(minutes=5)
    monitor.set_collection_modes(
        [
            dict(
                symbol=SYMBOL,
                mode="reference",
                valid_from=start,
                valid_to=boundary,
            ),
            dict(
                symbol=SYMBOL,
                mode="candles_only",
                valid_from=boundary,
                valid_to=None,
            ),
        ],
        start,
    )
    event = SimpleNamespace(
        symbol=SYMBOL,
        time=start,
        receipt_timestamp=start + timedelta(seconds=30),
        book_timestamp=None,
    )
    await monitor.check("orderbook", event)
    monitor.issue.assert_awaited()
    assert monitor.issue.await_args.args[2] == "latency"


async def test_price_poll_skips_candles_only_and_resumes():
    database = SimpleNamespace(insert_batch=AsyncMock())
    rest = SimpleNamespace(get=AsyncMock())
    quality = SimpleNamespace(issue=AsyncMock())
    eth = "ETH-USDT-SWAP"
    worker = Completeness(database, rest, quality, lambda: {SYMBOL, eth})
    sample = NOW.replace(second=0, microsecond=0)
    worker.collection_modes = [
        dict(symbol=SYMBOL, mode="candles_only", valid_from=sample, valid_to=None)
    ]
    ts = str(int(sample.timestamp() * 1000))
    pages = [
        [
            {"instId": SYMBOL, "markPx": "102", "ts": ts},
            {"instId": eth, "markPx": "102", "ts": ts},
        ],
        [
            {"instId": "BTC-USDT", "idxPx": "100", "ts": ts},
            {"instId": "ETH-USDT", "idxPx": "100", "ts": ts},
        ],
    ]
    rest.get.side_effect = [list(pages[0]), list(pages[1])]
    await worker.poll_prices(sample)
    stored = database.insert_batch.await_args.args[0]
    assert [event.symbol for event in stored] == [eth]
    assert quality.issue.await_count == 1
    assert quality.issue.await_args.args[:2] == ("mark_index", eth)
    worker.collection_modes = []
    rest.get.side_effect = [list(pages[0]), list(pages[1])]
    await worker.poll_prices(sample)
    stored = database.insert_batch.await_args.args[0]
    assert {event.symbol for event in stored} == {SYMBOL, eth}


def test_integrity_trade_checks_skip_every_collection_mode():
    for name in ("trade_gap_unrepaired", "trade_volume_over"):
        sql = CHECKS[name]
        assert "collection_modes" in sql
        assert "candles_only" not in sql
    assert "collection_modes" not in CHECKS["missing_candles"]

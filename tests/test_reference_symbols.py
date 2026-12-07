"""Reference intent is historical, never inferred from missing observations."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from test_m2 import NOW, SYMBOL, sources
from test_rolling_features import T, history

from backend.analysis.rules import evaluate
from backend.api.pipeline import hour_snapshot, window_snapshot
from backend.collector import cryptofeed_wrapper as feeds
from backend.collector.completeness import Completeness
from backend.features.audit import differences
from backend.features.calculator import calculate_features
from backend.features.cross_section import aggregate_query, cross_section
from backend.features.integrity import CHECKS
from backend.features.rolling import rolling
from backend.storage.collection_modes import (
    effective_minute,
    incomplete_day,
    reference,
    switch,
)


class ModesDB:
    def __init__(self):
        self.rows = []

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def fetch(self, query, *args):
        return [r.copy() for r in self.rows if not args or r["symbol"] == args[0]]

    async def execute(self, query, *args):
        if query.startswith("INSERT INTO collection_modes"):
            self.rows.append(
                dict(
                    symbol=args[0],
                    mode=args[1],
                    valid_from=args[2],
                    valid_to=None,
                    note=args[3],
                )
            )
        elif query.startswith("UPDATE collection_modes"):
            for row in self.rows:
                if row["symbol"] == args[0] and row["valid_to"] is None:
                    row["valid_to"] = args[1]


def test_effective_minute_and_historical_half_open_intervals():
    start = effective_minute(NOW.replace(second=59))
    assert start == NOW.replace(second=0) + timedelta(minutes=3)
    rows = [
        dict(symbol=SYMBOL, valid_from=start, valid_to=start + timedelta(minutes=2))
    ]
    assert not reference(rows, SYMBOL, start - timedelta(minutes=1))
    assert reference(rows, SYMBOL, start)
    assert not reference(rows, SYMBOL, start + timedelta(minutes=2))
    assert incomplete_day(rows, SYMBOL, start + timedelta(minutes=3))
    assert not incomplete_day(
        rows, SYMBOL, start.replace(hour=0, minute=0) + timedelta(days=1)
    )


async def test_switch_is_idempotent_and_preserves_closed_history():
    db = ModesDB()
    first = await switch(db, SYMBOL, "reference", "context", NOW)
    again = await switch(db, SYMBOL, "reference", None, NOW)
    assert first["effective_minute"] == again["effective_minute"]
    assert first["changed"] and not again["changed"] and len(db.rows) == 1
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, SYMBOL, "full", None, NOW)
    resumed = await switch(db, SYMBOL, "full", None, NOW + timedelta(minutes=5))
    assert db.rows[0]["valid_to"] == resumed["effective_minute"]
    assert reference(db.rows, SYMBOL, first["effective_minute"])
    assert not reference(db.rows, SYMBOL, resumed["effective_minute"])
    assert not (await switch(db, SYMBOL, "full", None, NOW + timedelta(minutes=9)))[
        "changed"
    ]


def test_reference_feature_ignores_inflight_trades_and_normalizes_coverage():
    data = sources()
    ordinary = calculate_features(SYMBOL, NOW, data, 0.01)
    unchanged = calculate_features(SYMBOL, NOW, dict(data, reference=False), 0.01)
    assert ordinary.model_dump() == unchanged.model_dump()
    row = calculate_features(SYMBOL, NOW, dict(data, reference=True), 0.01)
    assert row.trade_status == "NOT_COLLECTED"
    assert row.oi_status == "VALID"
    assert row.liq_status == "OBSERVED"
    assert row.long_liq_usd == 1 and row.short_liq_usd == 2
    assert row.coverage == row.quality == 1
    assert row.source_flags & 1  # Existing bit 0 is candles, not trades.
    assert not row.source_flags & 2
    for field in [
        "volume_usd",
        "buy_volume_usd",
        "sell_volume_usd",
        "delta_usd",
        "cvd",
        "trade_count",
        "buy_sell_ratio",
        "avg_trade_size_usd",
        "liquidation_intensity",
    ]:
        assert getattr(row, field) is None, field
    assert row.cvd_status == "NOT_COLLECTED"
    stored = row.model_dump()
    assert differences(stored, row.model_dump()) == {}
    after = calculate_features(SYMBOL, NOW, dict(data, incomplete_cvd_day=True), 0.01)
    assert after.trade_status == ordinary.trade_status
    assert after.cvd is None and after.cvd_status == "INCOMPLETE_DAY"
    assert ordinary.cvd is not None


def test_candles_only_minute_keeps_the_candle_and_nulls_other_sources():
    data = sources()
    data["long_short"] = {
        "all_accounts": dict(time=NOW, ratio=1.2),
        "top_accounts": dict(time=NOW, ratio=0.8),
    }
    data["basis"] = {
        "mark": dict(close=106, revised=False),
        "index": dict(close=105, revised=False),
    }
    row = calculate_features(SYMBOL, NOW, dict(data, candles_only=True), 0.01)
    assert row.price_close == 105 and row.volume == 20
    assert row.coverage == row.quality == 1
    assert row.source_flags == 1
    for name in (
        "trade_status",
        "cvd_status",
        "oi_status",
        "funding_status",
        "book_status",
        "basis_status",
        "obi_10bps_status",
        "account_ls_status",
        "top_account_ls_status",
        "liq_status",
    ):
        assert getattr(row, name) == "NOT_COLLECTED", name
    for name in (
        "volume_usd",
        "oi",
        "oi_usd",
        "funding_rate",
        "obi",
        "long_liq_usd",
        "short_liq_usd",
        "liq_count",
        "account_ls_ratio",
        "mark_close",
        "index_close",
        "basis_mark_index_bps",
    ):
        assert getattr(row, name) is None, name
    blank = calculate_features(SYMBOL, NOW, dict(candles=[], candles_only=True), 0.01)
    assert blank.coverage == 0 and blank.source_flags == 0
    assert blank.price_close is None
    assert blank.trade_status == blank.oi_status == blank.liq_status == "NOT_COLLECTED"


def test_trade_window_with_reference_minute_never_returns_partial_number():
    rows = history()
    rows[-2]["trade_status"] = "NOT_COLLECTED"
    result = rolling(rows, (15,), T, T, T + timedelta(days=1))[0]
    assert result.trade_status_15m == "NOT_COLLECTED"
    assert result.volume_usd_15m is result.delta_usd_15m is None
    assert result.liq_status_15m == "VALID"


def test_cagg_uses_intent_not_valid_count_and_ranking_excludes_reference():
    sql = aggregate_query((1440, 4320))
    assert "FROM collection_modes" in sql and "trade_not_collected_72h" in sql
    assert "market_features_status_1h" in sql
    summary = dict(symbol=SYMBOL, reference_symbol=True)
    assert cross_section([summary], [], (15,), T, T + timedelta(days=1)) == []


def test_trade_rules_explain_intent_without_changing_other_rules():
    base = SimpleNamespace(trade_status_24h="NOT_COLLECTED")
    result = evaluate(base)
    assert result[2].verdict == "INSUFFICIENT"
    assert any(c.label == "参考币不采集成交" for c in result[2].conditions)
    assert any(c.status == "NOT_COLLECTED" for c in result[2].conditions)


def test_pipeline_does_not_treat_reference_as_a_gap():
    rows = [
        dict(
            time=T,
            source="trade",
            status="NOT_COLLECTED",
            count=2,
            final_count=2,
            quality_sum=2,
            quality_count=2,
            symbols=2,
        )
    ]
    result, _ = window_snapshot(rows, T)
    assert result["sources"]["trade"]["NOT_COLLECTED"] == 2
    assert result["minutes"][0].non_valid["trade"] == 0
    assert hour_snapshot(rows, T, 2).non_valid["trade"] == 0


async def test_completeness_skips_reference_before_http_but_full_reaches_repair():
    owner = object.__new__(Completeness)
    owner.collection_modes = [dict(symbol=SYMBOL, valid_from=NOW, valid_to=None)]
    owner.database = ModesDB()
    owner.database.fetchval = AsyncMock(return_value=False)
    owner.trade_minute = AsyncMock(return_value=[])
    owner.attempts = {}
    owner.counts = {}
    await owner.repair_trade(SYMBOL, NOW, 20)
    owner.trade_minute.assert_not_awaited()
    # Raise at the full source read: proves full pairs are admitted to repair.
    owner.trade_minute.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await owner.repair_trade("ALT-USDT-SWAP", NOW, 20)
    owner.trade_minute.assert_awaited_once()


def test_feed_build_has_per_channel_scope(monkeypatch):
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
    owner.settings = SimpleNamespace(
        orderbook_rest_enabled=True, orderbook_depth=10, feed_timeout_seconds=30
    )
    owner._build_feed(set(mapping.values()))
    subscriptions = factory.call_args.kwargs["subscription"]
    assert subscriptions[feeds.TRADES] == ["ALT-USDT-PERP"]
    for channel in [
        feeds.OPEN_INTEREST,
        feeds.FUNDING,
        feeds.LIQUIDATIONS,
        feeds.CANDLES,
    ]:
        assert set(subscriptions[channel]) == set(mapping)


def test_integrity_and_migration_contracts():
    for name in ["trade_gap_unrepaired", "trade_volume_over"]:
        assert "collection_modes" in CHECKS[name]
    migration = Path("scripts/migrate_collection_modes.sql").read_text()
    assert (
        "EXCLUDE USING gist" in migration
        and "tstzrange(valid_from,valid_to,'[)')" in migration
    )
    assert "INSERT INTO collection_modes" not in migration


async def test_quality_monitor_ignores_reference_trade_gaps_and_silence():
    from backend.collector.quality_monitor import QualityMonitor

    owner = QualityMonitor(SimpleNamespace(), SimpleNamespace(), SimpleNamespace())
    owner.collection_modes = [dict(symbol=SYMBOL, valid_from=NOW, valid_to=None)]
    owner.issue = AsyncMock()
    event = SimpleNamespace(symbol=SYMBOL, time=NOW)
    await owner.check("trade", event)
    owner.last_received[("trade", SYMBOL)] = NOW.timestamp() - 600
    await owner.check_silence(NOW.timestamp())
    owner.issue.assert_not_awaited()


async def test_mode_poll_only_rebuilds_a_changed_trade_set():
    owner = object.__new__(feeds.CryptofeedWrapper)
    db = ModesDB()
    db.rows = [dict(symbol=SYMBOL, mode="reference", valid_from=NOW, valid_to=None)]
    owner.database = db
    owner.quality = SimpleNamespace()
    owner.completeness = SimpleNamespace()
    owner.reference_symbols = set()
    owner.subscribed_reference_symbols = set()

    async def switched(_symbols):
        owner.subscribed_reference_symbols = set(owner.reference_symbols)

    owner.setup_feeds = AsyncMock(side_effect=switched)
    await owner.poll_collection_modes()
    assert owner.reference_symbols == {SYMBOL}
    await owner.poll_collection_modes()
    owner.setup_feeds.assert_awaited_once_with(None)
    assert owner.quality.collection_modes == owner.completeness.collection_modes


def test_installed_cryptofeed_accepts_per_channel_subscription():
    from inspect import signature

    from cryptofeed.feed import Feed

    assert "subscription" in signature(Feed.__init__).parameters


def test_reference_baseline_does_not_require_a_stored_trade():
    from backend.storage.collection_modes import reference_floors

    rows = [dict(symbol=SYMBOL, valid_from=NOW, valid_to=None)]
    assert reference_floors(rows, {SYMBOL}, NOW) == {}
    assert reference_floors(rows, {SYMBOL}, NOW + timedelta(minutes=1)) == {SYMBOL: NOW}


def test_analysis_context_counts_intent_and_does_not_show_a_partial_hour():
    from backend.analysis.snapshot import chart_quality

    rows = [
        dict(time=NOW, is_final=True, trade_status="VALID", delta_usd=10),
        dict(
            time=NOW + timedelta(minutes=1),
            is_final=True,
            trade_status="NOT_COLLECTED",
            delta_usd=None,
        ),
        dict(
            time=NOW + timedelta(minutes=2),
            is_final=True,
            trade_status="VALID",
            delta_usd=10,
        ),
    ]
    series, quality = chart_quality(rows, NOW + timedelta(minutes=2))
    assert series[-1].delta_usd is None
    assert quality.sources["trade"].not_collected == 1
    assert not any(
        m.source == "trade" and m.status == "NOT_COLLECTED"
        for m in quality.non_valid_minutes
    )


def test_legacy_analysis_and_case_windows_do_not_average_partial_trade_inputs():
    from backend.cases.representation import feature_snapshot

    rows = [
        dict(
            trade_status="VALID",
            buy_sell_ratio=2,
            liquidation_intensity=3,
            price_change_pct=1,
        ),
        dict(
            trade_status="NOT_COLLECTED",
            buy_sell_ratio=None,
            liquidation_intensity=None,
            price_change_pct=3,
        ),
    ]
    result = feature_snapshot(rows)
    assert result["trade_status"] == "NOT_COLLECTED"
    assert result["metrics"]["buy_sell_ratio"] is None
    assert result["metrics"]["liquidation_intensity"] is None
    assert result["metrics"]["price_change_pct"] == 2
    assert "trade_status" not in feature_snapshot(rows[:1])


def test_modes_schema_has_one_source_after_m2_in_bootstrap():
    init = Path("scripts/init_db.sql").read_text()
    assert "CREATE TABLE IF NOT EXISTS collection_modes" not in init
    assert "ADD COLUMN IF NOT EXISTS cvd_status" not in init
    bootstrap = Path("ci/backend.sh").read_text()
    ordered = bootstrap.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    start = ordered.index("migrate_retire_oi_direction")
    assert ordered[start : start + 3] == [
        "migrate_retire_oi_direction",
        "migrate_case_library",
        "migrate_collection_modes",
    ]


@pytest.mark.parametrize("cvd_status", [None, "INCOMPLETE_DAY", "NOT_COLLECTED"])
def test_library_cvd_design_states_are_not_gaps(cvd_status):
    from backend.api.routes.library import quality

    rows = [
        dict(
            is_final=True,
            trade_status="VALID",
            book_status="VALID",
            cvd_status=cvd_status,
        )
    ]
    columns = ["trade_status", "book_status", "cvd_status"]
    result = quality(rows, 1, columns)
    assert result["gap_minutes"] == 0
    assert result["status_counts"]["cvd_status"] == {cvd_status or "NULL": 1}
    rows[0]["book_status"] = None
    assert quality(rows, 1, columns)["gap_minutes"] == 1

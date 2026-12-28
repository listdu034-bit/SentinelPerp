"""Pure unit tests for backend.binance.features_proof (Step S5)."""

from __future__ import annotations

import ast
import inspect
import random
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from backend.binance import features_proof
from backend.binance.features import EXTRA_COLUMNS, build_feature_row
from backend.binance.features_proof import (
    _audit_floor,
    audit_final_minutes,
    compare_feature_rows,
)
from backend.features.audit import ABS_TOL, REL_TOL
from backend.features.models import MarketFeature1Min
from tests.test_bn_features_loader import _sample_sources

T0 = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


def _sample_row(
    symbol: str = "BTC-USDT-SWAP",
    minute: datetime = T0,
    **overrides: Any,
) -> dict[str, Any]:
    row = MarketFeature1Min(
        symbol=symbol,
        time=minute,
        price_open=100.0,
        price_high=101.0,
        price_low=99.0,
        price_close=100.5,
        volume=10.0,
        volume_usd=1005.0,
        trade_count=5,
        trade_status="VALID",
        top_account_ls_status="NOT_COLLECTED",
        coverage=0.8,
        quality=0.8,
        source_flags=1,
        age_seconds=0,
        is_final=True,
        revision_count=0,
    ).model_dump()
    for col in EXTRA_COLUMNS:
        row[col] = None
    row["data_source"] = "live"
    row["funding_interval_hours"] = 8
    row.update(overrides)
    return row


class _FakeConn:
    """Read-only asyncpg connection double; fails immediately on any write."""

    def __init__(
        self,
        *,
        raw_min: datetime | None,
        feat_min: datetime | None,
        candidates: list[datetime],
        stored_by_minute: dict[datetime, list[dict[str, Any]]],
    ):
        self.raw_min = raw_min
        self.feat_min = feat_min
        self.candidates = candidates
        self.stored_by_minute = stored_by_minute
        self.transactions: list[tuple[str | None, bool | None]] = []
        self.queries: list[tuple[str, tuple[Any, ...]]] = []
        self._in_tx = False
        self.active_tx: tuple[str | None, bool | None] | None = None

    def is_in_transaction(self) -> bool:
        return self._in_tx

    @asynccontextmanager
    async def transaction(
        self, *, isolation: str | None = None, readonly: bool | None = None
    ):
        self.transactions.append((isolation, readonly))
        self._in_tx = True
        self.active_tx = (isolation, readonly)
        try:
            yield self
        finally:
            self._in_tx = False
            self.active_tx = None

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        assert self._in_tx, "fetchrow must run inside read-only transaction"
        self.queries.append((sql, args))
        if "bn_kline_1m" in sql and "raw_min" in sql:
            return {"raw_min": self.raw_min, "feat_min": self.feat_min}
        raise AssertionError(f"Unexpected fetchrow SQL: {sql}")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        assert self._in_tx, "fetch must run inside read-only transaction"
        self.queries.append((sql, args))
        if "SELECT DISTINCT time FROM bn.market_features_1m" in sql:
            floor = args[0]
            return [{"time": t} for t in self.candidates if t >= floor]
        if "SELECT * FROM bn.market_features_1m" in sql:
            return list(self.stored_by_minute.get(args[0], ()))
        raise AssertionError(f"Unexpected fetch SQL: {sql}")

    async def execute(self, sql: str, *args: Any) -> None:
        raise AssertionError(f"Audit must never execute writes: {sql}")

    async def executemany(self, sql: str, *args: Any) -> None:
        raise AssertionError(f"Audit must never executemany writes: {sql}")


class _FakePool:
    def __init__(self, conn: _FakeConn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


def test_module_has_no_okx_compare_or_binance_collector_imports():
    assert not hasattr(features_proof, "compare_okx")
    tree = ast.parse(inspect.getsource(features_proof))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    forbidden = (
        "cryptofeed",
        "ccxt",
        "backend.binance.refill",
        "backend.binance.ingest",
        "backend.binance.rest",
        "backend.binance.feeds",
        "backend.binance.main",
    )
    for mod in forbidden:
        assert all(name != mod and not name.startswith(f"{mod}.") for name in imported)


def test_compare_feature_rows_identical_and_revision_count_ignored():
    stored = _sample_row(revision_count=0)
    fresh = _sample_row(revision_count=99)
    assert compare_feature_rows(stored, fresh) == {}


def test_compare_feature_rows_float_tolerance_and_zero_boundary(monkeypatch):
    stored = _sample_row(price_close=100.0, volume_usd=0.0)
    within = _sample_row(
        price_close=100.0 * (1.0 + REL_TOL / 10),
        volume_usd=0.0,
    )
    assert compare_feature_rows(stored, within) == {}

    beyond = _sample_row(price_close=100.01, volume_usd=0.0)
    diffs = compare_feature_rows(stored, beyond)
    assert set(diffs) == {"price_close"}
    assert diffs["price_close"] == {"stored": 100.0, "recomputed": 100.01}

    zero_vs_tiny = _sample_row(price_close=100.0, volume_usd=ABS_TOL / 2)
    assert set(compare_feature_rows(stored, zero_vs_tiny)) == {"volume_usd"}

    # Extra float column follows the exact same tolerance and zero-vs-nonzero rules.
    monkeypatch.setattr(
        features_proof,
        "EXTRA_COLUMNS",
        ("data_source", "funding_interval_hours", "extra_metric"),
    )
    a = _sample_row(extra_metric=1.0)
    b = _sample_row(extra_metric=1.0 + ABS_TOL / 10)
    assert compare_feature_rows(a, b) == {}
    assert set(
        compare_feature_rows(
            _sample_row(extra_metric=0.0), _sample_row(extra_metric=ABS_TOL / 2)
        )
    ) == {"extra_metric"}


@pytest.mark.parametrize(
    "col,stored_val,fresh_val",
    [
        ("price_close", None, 100.0),
        ("price_close", 100.0, None),
        ("trade_status", "VALID", "MISSING"),
        ("data_source", "live", "backfill"),
        ("data_source", None, "live"),
        ("funding_interval_hours", 8, 4),
        ("funding_interval_hours", None, 8),
    ],
)
def test_compare_feature_rows_detects_none_and_extra_column_diffs(
    col: str, stored_val: Any, fresh_val: Any
):
    stored = _sample_row(**{col: stored_val})
    fresh = _sample_row(**{col: fresh_val})
    diffs = compare_feature_rows(stored, fresh)
    assert diffs == {col: {"stored": stored_val, "recomputed": fresh_val}}


def test_audit_floor_handles_fresh_deploy_and_retention_truncation():
    midday = datetime(2026, 12, 14, 6, 15, tzinfo=timezone.utc)
    midnight = datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc)
    late_night = datetime(2026, 12, 14, 23, 30, tzinfo=timezone.utc)

    # Fresh deploy: no features older than raw_min -> keep raw_min for day-1 audits.
    assert _audit_floor(midday, retention_truncated=False) == midday

    # Truncated at UTC midnight -> advance 59m for full 60-minute candle window.
    assert _audit_floor(midnight, retention_truncated=True) == datetime(
        2026, 12, 14, 0, 59, tzinfo=timezone.utc
    )

    # Truncated mid-day -> advance to next UTC midnight for full UTC-day CVD.
    assert _audit_floor(midday, retention_truncated=True) == datetime(
        2026, 12, 15, 0, 0, tzinfo=timezone.utc
    )

    # Truncated late night -> max(raw_min + 59m, next_midnight) = next day 00:29.
    assert _audit_floor(late_night, retention_truncated=True) == datetime(
        2026, 12, 15, 0, 29, tzinfo=timezone.utc
    )


@pytest.mark.asyncio
async def test_audit_final_minutes_empty_and_nonpositive_n():
    conn = _FakeConn(
        raw_min=None,
        feat_min=None,
        candidates=[],
        stored_by_minute={},
    )
    pool = _FakePool(conn)

    assert await audit_final_minutes(pool, 0) == {
        "minutes_checked": 0,
        "rows_checked": 0,
        "differences": {},
    }
    assert conn.queries == []

    report = await audit_final_minutes(pool, 5, seed=7)
    assert report == {"minutes_checked": 0, "rows_checked": 0, "differences": {}}
    assert conn.transactions == [("repeatable_read", True)]


@pytest.mark.asyncio
async def test_audit_final_minutes_exact_match_seeded_readonly(monkeypatch):
    candidates = [T0 + timedelta(minutes=i) for i in range(10)]
    stored_by_minute = {
        m: [
            _sample_row("BTC-USDT-SWAP", m, revision_count=3),
            _sample_row("ETH-USDT-SWAP", m, price_close=2000.0, revision_count=1),
        ]
        for m in candidates
    }
    conn = _FakeConn(
        raw_min=T0,
        feat_min=T0,
        candidates=candidates,
        stored_by_minute=stored_by_minute,
    )
    pool = _FakePool(conn)
    seen_minutes: list[datetime] = []

    async def fake_load_minute(db: Any, minute: datetime, *, symbols: Any = None):
        assert db is conn
        assert conn.is_in_transaction()
        assert conn.active_tx == ("repeatable_read", True)
        seen_minutes.append(minute)
        return {sym: {"symbol": sym, "minute": minute} for sym in symbols}

    def fake_build(sym: str, minute: datetime, src: Any, *, is_final: bool):
        assert is_final is True
        price = 2000.0 if sym == "ETH-USDT-SWAP" else 100.5
        return _sample_row(sym, minute, price_close=price, revision_count=0)

    monkeypatch.setattr(features_proof, "load_minute", fake_load_minute)
    monkeypatch.setattr(features_proof, "build_feature_row", fake_build)

    report = await audit_final_minutes(pool, 3, seed=42)
    expected_sampled = sorted(random.Random(42).sample(candidates, 3))
    assert seen_minutes == expected_sampled
    assert report == {"minutes_checked": 3, "rows_checked": 6, "differences": {}}
    # 1 initial snapshot + 3 per-minute snapshots, all READ ONLY repeatable_read.
    assert conn.transactions == [("repeatable_read", True)] * 4
    # Ensure zero OKX table references in any SQL issued.
    for sql, _ in conn.queries:
        assert "long_short_ratios" not in sql
        assert "public.market_features_1m" not in sql


@pytest.mark.asyncio
async def test_audit_final_minutes_counts_column_and_missing_symbol_diffs(monkeypatch):
    m0 = T0
    m1 = T0 + timedelta(minutes=1)
    m2 = T0 + timedelta(minutes=2)
    stored_by_minute = {
        m0: [
            _sample_row(
                "BTC-USDT-SWAP",
                m0,
                price_close=100.5,
                funding_interval_hours=8,
                revision_count=5,
            ),
            _sample_row("DELISTED-USDT-SWAP", m0),
        ],
        m1: [
            _sample_row("BTC-USDT-SWAP", m1, data_source="live", price_close=100.5),
        ],
        # Simulate vanished minute (empty rows) — skipped cleanly.
        m2: [],
    }
    conn = _FakeConn(
        raw_min=m0,
        feat_min=m0,
        candidates=[m0, m1, m2],
        stored_by_minute=stored_by_minute,
    )
    pool = _FakePool(conn)
    loaded_minutes: list[datetime] = []

    async def fake_load_minute(db: Any, minute: datetime, *, symbols: Any = None):
        loaded_minutes.append(minute)
        # Omit DELISTED-USDT-SWAP to simulate symbol missing from active loader.
        return {sym: {"symbol": sym} for sym in symbols if sym != "DELISTED-USDT-SWAP"}

    def fake_build(sym: str, minute: datetime, src: Any, *, is_final: bool):
        if minute == m0:
            return _sample_row(
                sym,
                minute,
                price_close=101.0,
                funding_interval_hours=4,
                revision_count=0,
            )
        return _sample_row(sym, minute, data_source="backfill", price_close=102.0)

    monkeypatch.setattr(features_proof, "load_minute", fake_load_minute)
    monkeypatch.setattr(features_proof, "build_feature_row", fake_build)

    report = await audit_final_minutes(pool, 10, seed=1)
    assert loaded_minutes == [m0, m1]
    assert report == {
        "minutes_checked": 2,
        "rows_checked": 3,
        "differences": {
            "data_source": 1,
            "funding_interval_hours": 1,
            "missing_symbol": 1,
            "price_close": 2,
        },
    }


@pytest.mark.asyncio
async def test_audit_final_minutes_applies_retention_floor_when_truncated(monkeypatch):
    feat_min = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
    raw_min = datetime(2026, 12, 14, 6, 15, tzinfo=timezone.utc)
    bad_min = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
    good_min = datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc)

    conn = _FakeConn(
        raw_min=raw_min,
        feat_min=feat_min,
        candidates=[bad_min, good_min],
        stored_by_minute={
            bad_min: [_sample_row("BTC-USDT-SWAP", bad_min)],
            good_min: [_sample_row("BTC-USDT-SWAP", good_min)],
        },
    )
    pool = _FakePool(conn)
    audited: list[datetime] = []

    async def fake_load_minute(db: Any, minute: datetime, *, symbols: Any = None):
        audited.append(minute)
        return {sym: {} for sym in symbols}

    def fake_build(sym: str, minute: datetime, src: Any, *, is_final: bool):
        return _sample_row(sym, minute)

    monkeypatch.setattr(features_proof, "load_minute", fake_load_minute)
    monkeypatch.setattr(features_proof, "build_feature_row", fake_build)

    report = await audit_final_minutes(pool, 5, seed=0)
    assert audited == [good_min]
    assert report == {"minutes_checked": 1, "rows_checked": 1, "differences": {}}
    # Candidate query received next UTC midnight as $1 floor.
    distinct_q = [q for q in conn.queries if "DISTINCT time" in q[0]]
    assert distinct_q[0][1] == (good_min,)


@pytest.mark.asyncio
async def test_audit_final_minutes_tier_since_rule_zero_differences(monkeypatch):
    promo = T0
    m_before = promo - timedelta(minutes=5)
    m_after_5 = promo + timedelta(minutes=5)
    m_after_20 = promo + timedelta(minutes=20)

    sources_by_minute = {
        m_before: {
            "XNY-USDT-SWAP": _sample_sources(
                m_before, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
            ),
        },
        m_after_5: {
            "XNY-USDT-SWAP": _sample_sources(
                m_after_5, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
            ),
            "NULL-USDT-SWAP": _sample_sources(
                m_after_5, ratio_age_seconds=1000, ratio_tier="fast", tier_since=None
            ),
        },
        m_after_20: {
            "XNY-USDT-SWAP": _sample_sources(
                m_after_20, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
            ),
            "SLOW-USDT-SWAP": _sample_sources(
                m_after_20, ratio_age_seconds=1700, ratio_tier="slow", tier_since=promo
            ),
        },
    }
    stored_by_minute = {
        m: [
            build_feature_row(sym, m, src, is_final=True)
            for sym, src in sym_map.items()
        ]
        for m, sym_map in sources_by_minute.items()
    }
    # Sanity-check stored statuses match the grace-window rule
    assert stored_by_minute[m_before][0]["account_ls_status"] == "VALID"
    assert stored_by_minute[m_after_5][0]["account_ls_status"] == "VALID"
    assert stored_by_minute[m_after_5][1]["account_ls_status"] == "VALID"
    assert stored_by_minute[m_after_20][0]["account_ls_status"] == "STALE"
    assert stored_by_minute[m_after_20][1]["account_ls_status"] == "STALE"

    conn = _FakeConn(
        raw_min=m_before,
        feat_min=m_before,
        candidates=[m_before, m_after_5, m_after_20],
        stored_by_minute=stored_by_minute,
    )
    pool = _FakePool(conn)

    async def fake_load_minute(db: Any, minute: datetime, *, symbols: Any = None):
        return {sym: sources_by_minute[minute][sym] for sym in symbols}

    monkeypatch.setattr(features_proof, "load_minute", fake_load_minute)

    report = await audit_final_minutes(pool, 10, seed=1)
    assert report == {"minutes_checked": 3, "rows_checked": 5, "differences": {}}


def test_compare_feature_rows_checks_spot_extra_columns():
    base = _sample_row(
        spot_status="VALID",
        spot_volume_usd=3000.0,
        spot_taker_buy_usd=2000.0,
        spot_delta_usd=1000.0,
        spot_trades=40,
        spot_share=0.75,
        spot_premium=0.01,
    )
    assert compare_feature_rows(base, dict(base)) == {}
    mutated = {
        **base,
        "spot_status": "MISSING",
        "spot_share": 0.5,
        "spot_premium": 0.02,
    }
    diffs = compare_feature_rows(base, mutated)
    assert set(diffs) == {"spot_status", "spot_share", "spot_premium"}

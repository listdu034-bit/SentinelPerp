"""Pure unit tests for backend.binance.history_proof (Step S6)."""

from __future__ import annotations

import ast
import inspect
import json
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np
import pytest

from backend.binance import history_proof
from backend.binance.features import EXTRA_COLUMNS
from backend.binance.history_proof import (
    compare_overlap_rows,
    coverage_report,
    spot_audit_archive,
)
from backend.features.audit import ABS_TOL, REL_TOL
from backend.features.models import MarketFeature1Min

T0 = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)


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
        buy_volume_usd=600.0,
        sell_volume_usd=405.0,
        delta_usd=195.0,
        trade_count=5,
        trade_status="VALID",
        oi=50.0,
        oi_usd=5025.0,
        oi_status="VALID",
        funding_rate=0.0001,
        funding_status="VALID",
        mark_close=100.55,
        index_close=100.50,
        basis_mark_index_bps=4.975,
        basis_status="VALID",
        account_ls_ratio=1.25,
        account_ls_status="VALID",
        top_account_ls_status="NOT_COLLECTED",
        top_position_ls_ratio=1.40,
        top_position_ls_status="VALID",
        book_status="NOT_COLLECTED",
        obi_10bps_status="NOT_COLLECTED",
        liq_status="NOT_COLLECTED",
        coverage=0.8,
        quality=0.8,
        source_flags=1,
        age_seconds=0,
        is_final=True,
        revision_count=0,
    ).model_dump()
    for col in EXTRA_COLUMNS:
        row[col] = None
    row["data_source"] = "archive"
    row["funding_interval_hours"] = 8
    row.update(overrides)
    return row


class _FakeConn:
    """Strictly read-only asyncpg connection double; fails on any write."""

    def __init__(
        self,
        *,
        coverage_rows: list[dict[str, Any]] | None = None,
        progress_rows: list[dict[str, Any]] | None = None,
        archive_rows: list[dict[str, Any]] | None = None,
    ):
        self.coverage_rows = list(coverage_rows or [])
        self.progress_rows = list(progress_rows or [])
        self.archive_rows = list(archive_rows or [])
        self.transactions: list[tuple[str | None, bool | None]] = []
        self.queries: list[tuple[str, tuple[Any, ...]]] = []
        self._in_tx = False

    def is_in_transaction(self) -> bool:
        return self._in_tx

    @asynccontextmanager
    async def transaction(
        self, *, isolation: str | None = None, readonly: bool | None = None
    ):
        self.transactions.append((isolation, readonly))
        self._in_tx = True
        try:
            yield self
        finally:
            self._in_tx = False

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        assert self._in_tx, "fetch must run inside read-only transaction"
        self.queries.append((sql, args))
        if "GROUP BY 1 ORDER BY 1" in sql and "bn.market_features_1m" in sql:
            return list(self.coverage_rows)
        if "FROM bn.history_progress" in sql:
            since, until = args
            return [r for r in self.progress_rows if since <= r["day"] <= until]
        if "SELECT DISTINCT time FROM bn.market_features_1m" in sql:
            times = sorted(
                {
                    r["time"].astimezone(timezone.utc)
                    for r in self.archive_rows
                    if r.get("data_source") == "archive"
                }
            )
            return [{"time": t} for t in times]
        if "SELECT symbol, time FROM bn.market_features_1m" in sql:
            allowed = {t.astimezone(timezone.utc) for t in args[0]}
            pairs = sorted(
                (str(r["symbol"]), r["time"].astimezone(timezone.utc))
                for r in self.archive_rows
                if r.get("data_source") == "archive"
                and r["time"].astimezone(timezone.utc) in allowed
            )
            return [{"symbol": s, "time": t} for s, t in pairs]
        if "FROM unnest($1::text[], $2::timestamptz[])" in sql:
            wanted = {
                (str(s), t.astimezone(timezone.utc)) for s, t in zip(args[0], args[1])
            }
            matched = [
                dict(r)
                for r in self.archive_rows
                if r.get("data_source") == "archive"
                and (str(r["symbol"]), r["time"].astimezone(timezone.utc)) in wanted
            ]
            matched.sort(key=lambda r: (str(r["symbol"]), r["time"]))
            return matched
        raise AssertionError(f"Unexpected SQL: {sql}")

    async def execute(self, sql: str, *args: Any) -> None:
        raise AssertionError(f"Proof must never execute writes: {sql}")

    async def executemany(self, sql: str, *args: Any) -> None:
        raise AssertionError(f"Proof must never executemany writes: {sql}")


class _FakePool:
    def __init__(self, conn: _FakeConn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


def test_ast_import_and_source_hygiene():
    source = inspect.getsource(history_proof)
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    forbidden_modules = (
        "cryptofeed",
        "ccxt",
        "okx",
        "backend.binance.refill",
        "backend.binance.ingest",
        "backend.binance.rest",
        "backend.binance.feeds",
        "backend.binance.main",
    )
    for mod in forbidden_modules:
        assert all(name != mod and not name.startswith(f"{mod}.") for name in imported)
    lowered = source.lower()
    for forbidden_token in (
        "cryptofeed",
        "ccxt",
        "okx",
        "long_short_ratios",
        "public.market_features_1m",
    ):
        assert forbidden_token not in lowered


@pytest.mark.asyncio
async def test_coverage_report_per_month_and_missing_files():
    conn = _FakeConn(
        coverage_rows=[
            {
                "month": "2026-11",
                "coins": 2,
                "candles": 74880,
                "oi": 74000,
                "funding": 73500,
                "basis": 74800,
                "account_ls": 72000,
                "top_position_ls": 72100,
            },
            {
                "month": "2026-12",
                "coins": 3,
                "candles": 12960,
                "oi": 12900,
                "funding": 12800,
                "basis": 12950,
                "account_ls": 12500,
                "top_position_ls": 12600,
            },
        ],
        progress_rows=[
            {
                "symbol": "ETH-USDT-SWAP",
                "day": date(2026, 11, 5),
                "source_files": {
                    "klines": "ETHUSDT-1m-2026-11.zip",
                    "metrics": None,
                    "fundingRate": "missing",
                },
            },
            {
                "symbol": "BTC-USDT-SWAP",
                "day": date(2026, 11, 5),
                "source_files": json.dumps(
                    {"klines": "BTCUSDT-1m-2026-11.zip", "metrics": "MISSING"}
                ),
            },
            {
                "symbol": "SOL-USDT-SWAP",
                "day": date(2026, 12, 2),
                "source_files": None,
            },
        ],
    )
    report = await coverage_report(
        _FakePool(conn), date(2026, 11, 5), date(2026, 12, 3)
    )
    assert conn.transactions == [("repeatable_read", True)]
    # Verify [since, until + 1d) bounds on features and [since, until] on progress.
    feat_sql, feat_args = conn.queries[0]
    assert "data_source = 'archive'" in feat_sql
    assert feat_args == (
        datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc),
    )
    assert conn.queries[1][1] == (date(2026, 11, 5), date(2026, 12, 3))

    assert report["since"] == "2026-11-05"
    assert report["until"] == "2026-12-03"
    assert list(report["months"]) == ["2026-11", "2026-12"]

    nov = report["months"]["2026-11"]
    assert nov["coins"] == 2
    assert nov["expected_minutes"] == 2 * 26 * 1440
    assert nov["present_minutes"] == {
        "candles": 74880,
        "oi": 74000,
        "funding": 73500,
        "basis": 74800,
        "account_ls": 72000,
        "top_position_ls": 72100,
    }
    assert nov["missing_files_count"] == 3
    assert nov["missing_files"] == [
        {"symbol": "BTC-USDT-SWAP", "day": "2026-11-05", "source": "metrics"},
        {"symbol": "ETH-USDT-SWAP", "day": "2026-11-05", "source": "fundingRate"},
        {"symbol": "ETH-USDT-SWAP", "day": "2026-11-05", "source": "metrics"},
    ]

    dec = report["months"]["2026-12"]
    assert dec["coins"] == 3
    assert dec["expected_minutes"] == 3 * 3 * 1440
    assert dec["missing_files_count"] == 0
    assert dec["missing_files"] == []
    json.dumps(report, allow_nan=False)


@pytest.mark.asyncio
async def test_coverage_report_empty_window_and_progress_only_month():
    conn = _FakeConn()
    pool = _FakePool(conn)

    reversed_report = await coverage_report(pool, date(2026, 12, 5), date(2026, 11, 5))
    assert reversed_report == {
        "since": "2026-12-05",
        "until": "2026-11-05",
        "months": {},
    }
    assert conn.queries == []

    empty_db_report = await coverage_report(pool, date(2026, 11, 5), date(2026, 11, 6))
    assert empty_db_report == {
        "since": "2026-11-05",
        "until": "2026-11-06",
        "months": {},
    }
    assert conn.transactions == [("repeatable_read", True)]

    conn_prog = _FakeConn(
        progress_rows=[
            {
                "symbol": "BTC-USDT-SWAP",
                "day": date(2026, 11, 5),
                "source_files": {"klines": None},
            }
        ]
    )
    prog_only = await coverage_report(
        _FakePool(conn_prog), date(2026, 11, 5), date(2026, 11, 5)
    )
    assert prog_only["months"]["2026-11"] == {
        "coins": 0,
        "expected_minutes": 0,
        "present_minutes": {
            "candles": 0,
            "oi": 0,
            "funding": 0,
            "basis": 0,
            "account_ls": 0,
            "top_position_ls": 0,
        },
        "missing_files_count": 1,
        "missing_files": [
            {"symbol": "BTC-USDT-SWAP", "day": "2026-11-05", "source": "klines"}
        ],
    }


@pytest.mark.asyncio
async def test_spot_audit_archive_nonpositive_and_empty_table():
    conn = _FakeConn()
    pool = _FakePool(conn)

    async def never_called(_sym: str, _minute: datetime) -> dict[str, Any]:
        raise AssertionError("recompute_fn must not be called")

    assert await spot_audit_archive(pool, 0, recompute_fn=never_called) == {
        "minutes_checked": 0,
        "rows_checked": 0,
        "differences": {},
    }
    assert await spot_audit_archive(pool, -5, recompute_fn=never_called) == {
        "minutes_checked": 0,
        "rows_checked": 0,
        "differences": {},
    }
    assert conn.queries == []

    empty_res = await spot_audit_archive(pool, 10, recompute_fn=never_called, seed=1)
    assert empty_res == {"minutes_checked": 0, "rows_checked": 0, "differences": {}}
    assert conn.transactions == [("repeatable_read", True)]


@pytest.mark.asyncio
async def test_spot_audit_archive_seeded_deterministic_exact_and_readonly():
    archive_rows = [
        _sample_row(sym, T0 + timedelta(minutes=i), revision_count=4)
        for i in range(10)
        for sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
    ]
    # Include a live row that must never be selected.
    archive_rows.append(
        _sample_row("SOL-USDT-SWAP", T0, data_source="live", price_close=999.0)
    )
    conn = _FakeConn(archive_rows=archive_rows)
    pool = _FakePool(conn)
    seen_first: list[tuple[str, datetime]] = []

    async def recompute_first(sym: str, minute: datetime) -> dict[str, Any]:
        assert not conn.is_in_transaction(), "DB tx must close before recompute"
        seen_first.append((sym, minute))
        return _sample_row(sym, minute, revision_count=0)

    res1 = await spot_audit_archive(pool, 4, recompute_fn=recompute_first, seed=42)
    assert res1 == {"minutes_checked": 4, "rows_checked": 4, "differences": {}}
    assert conn.transactions == [("repeatable_read", True)]
    assert seen_first == sorted(seen_first)
    assert all(sym != "SOL-USDT-SWAP" for sym, _ in seen_first)

    # Same seed yields exact same sample; sync recompute_fn also supported.
    seen_second: list[tuple[str, datetime]] = []

    def recompute_sync(sym: str, minute: datetime) -> dict[str, Any]:
        seen_second.append((sym, minute))
        return _sample_row(sym, minute, revision_count=0)

    res2 = await spot_audit_archive(pool, 4, recompute_fn=recompute_sync, seed=42)
    assert res2 == res1
    assert seen_second == seen_first


@pytest.mark.asyncio
async def test_spot_audit_archive_fewer_minutes_than_n_and_mismatches():
    m0, m1 = T0, T0 + timedelta(minutes=1)
    archive_rows = [
        _sample_row("BTC-USDT-SWAP", m0, price_close=100.5, funding_interval_hours=8),
        _sample_row("ETH-USDT-SWAP", m0, price_close=2000.0),
        _sample_row("SOL-USDT-SWAP", m0, price_close=150.0),
        _sample_row("BTC-USDT-SWAP", m1, price_close=101.0),
    ]
    conn = _FakeConn(archive_rows=archive_rows)
    pool = _FakePool(conn)

    async def recompute_with_diffs(sym: str, minute: datetime) -> dict[str, Any] | None:
        if sym == "SOL-USDT-SWAP":
            return None
        if sym == "BTC-USDT-SWAP" and minute == m0:
            return _sample_row(sym, minute, price_close=105.0, funding_interval_hours=4)
        if sym == "ETH-USDT-SWAP":
            return _sample_row(sym, minute, price_close=2005.0)
        return _sample_row(sym, minute, price_close=101.0)

    # n=10 > total rows (4) and distinct minutes (2): checks all 4 rows.
    report = await spot_audit_archive(
        pool, 10, recompute_fn=recompute_with_diffs, seed=7
    )
    assert report == {
        "minutes_checked": 2,
        "rows_checked": 4,
        "differences": {
            "funding_interval_hours": 1,
            "missing_recomputed": 1,
            "price_close": 2,
        },
    }

    # n=3 with 2 distinct minutes and 4 total rows -> samples exactly 3 rows.
    partial = await spot_audit_archive(
        pool, 3, recompute_fn=lambda s, m: _sample_row(s, m), seed=7
    )
    assert partial["rows_checked"] == 3
    assert 1 <= partial["minutes_checked"] <= 2


def test_compare_overlap_rows_exact_match_and_distributions():
    tz_plus2 = timezone(timedelta(hours=2))
    live_rows: list[dict[str, Any]] = []
    archive_rows: list[dict[str, Any]] = []

    oi_pcts = [0.0, 0.5, 1.0, 2.0, 4.0]
    funding_bps = [0.0, 0.1, 0.2, 0.4, 0.8]
    basis_bps = [0.0, 0.5, 1.5, 2.5, 5.0]
    acc_ls_pcts = [0.0, 1.0, 2.0, 3.0, 6.0]
    top_ls_pcts = [0.0, 0.2, 0.4, 0.8, 1.6]

    for i in range(5):
        minute = T0 + timedelta(minutes=i)
        live = _sample_row(
            "BTC-USDT-SWAP",
            minute,
            data_source="live",
            price_open=100.0,
            price_high=102.0,
            price_low=98.0,
            price_close=100.0,
            volume=10.0,
            volume_usd=1000.0,
            delta_usd=0.0,
            oi_usd=1000.0,
            funding_rate=-0.0002,
            basis_mark_index_bps=-2.0,
            account_ls_ratio=2.0,
            top_position_ls_ratio=2.5,
        )
        arch = _sample_row(
            "BTC-USDT-SWAP",
            minute.astimezone(tz_plus2),
            data_source="archive",
            price_open=100.0 * (1.0 + REL_TOL / 10),
            price_high=102.0,
            price_low=98.0,
            price_close=100.0,
            volume=10.0,
            volume_usd=1000.0,
            delta_usd=0.0,
            oi_usd=1000.0 * (1.0 + oi_pcts[i] / 100.0),
            funding_rate=-0.0002 + funding_bps[i] / 10000.0,
            basis_mark_index_bps=-2.0 + basis_bps[i],
            account_ls_ratio=2.0 * (1.0 + acc_ls_pcts[i] / 100.0),
            top_position_ls_ratio=2.5 * (1.0 + top_ls_pcts[i] / 100.0),
        )
        live_rows.append(live)
        archive_rows.append(arch)

    # Extra unmatched rows on each side.
    live_rows.append(_sample_row("ETH-USDT-SWAP", T0, data_source="live"))
    archive_rows.append(_sample_row("SOL-USDT-SWAP", T0, data_source="archive"))

    report = compare_overlap_rows(live_rows, archive_rows)
    assert report["overlap_rows"] == 5
    assert report["live_only"] == 1
    assert report["archive_only"] == 1
    assert report["exact_mismatches"] == {}

    expected = {
        "oi_usd_diff_pct": oi_pcts,
        "funding_diff_bps": funding_bps,
        "basis_diff_bps": basis_bps,
        "account_ls_diff_pct": acc_ls_pcts,
        "top_position_ls_diff_pct": top_ls_pcts,
    }
    for key, vals in expected.items():
        assert report[key]["count"] == 5
        assert report[key]["median"] == pytest.approx(float(np.percentile(vals, 50)))
        assert report[key]["p95"] == pytest.approx(float(np.percentile(vals, 95)))
    json.dumps(report, allow_nan=False)


def test_compare_overlap_rows_mismatches_zero_strictness_and_non_valid():
    live = _sample_row(
        "BTC-USDT-SWAP",
        T0,
        data_source="live",
        price_close=100.0,
        delta_usd=0.0,
        volume=10.0,
        oi_usd=0.0,
        oi_status="VALID",
        funding_status="STALE",
        basis_status="MISSING",
        account_ls_status="VALID",
        account_ls_ratio=None,
        top_position_ls_status="NOT_COLLECTED",
    )
    arch = _sample_row(
        "BTC-USDT-SWAP",
        T0,
        data_source="archive",
        price_close=100.5,
        delta_usd=ABS_TOL / 2,  # Zero must not equal tiny nonzero via tolerance.
        volume=None,
        oi_usd=10.0,
        oi_status="VALID",
        funding_status="VALID",
        basis_status="VALID",
        account_ls_status="VALID",
        account_ls_ratio=1.2,
        top_position_ls_status="VALID",
    )
    report = compare_overlap_rows([live], [arch])
    assert report["overlap_rows"] == 1
    assert report["exact_mismatches"] == {
        "delta_usd": 1,
        "price_close": 1,
        "volume": 1,
    }
    for metric in (
        "oi_usd_diff_pct",
        "funding_diff_bps",
        "basis_diff_bps",
        "account_ls_diff_pct",
        "top_position_ls_diff_pct",
    ):
        assert report[metric] == {"count": 0, "median": None, "p95": None}

    empty = compare_overlap_rows([], [])
    assert empty["overlap_rows"] == 0
    assert empty["exact_mismatches"] == {}
    assert empty["oi_usd_diff_pct"] == {"count": 0, "median": None, "p95": None}

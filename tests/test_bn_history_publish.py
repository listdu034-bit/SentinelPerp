"""Unit tests for S6 v2 publish phase and bn NULL-liquidation hourly rollup."""

from __future__ import annotations

import json
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from typing import Any

import pytest

from backend.binance import features_main
from backend.binance.features import (
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
)
from backend.binance.history_publish import (
    _ARCHIVE_HOURLY_UPSERT_SQL,
    PUBLISH_LOCK_TIMEOUT_SQL,
    PUBLISH_STATEMENT_TIMEOUT_SQL,
    publish_history,
    verify_publish_readiness,
)
from backend.features.hourly import (
    AGGREGATE_SQL,
    BN_AGGREGATE_SQL,
    BN_PLAN_SQL,
    BN_UPSERT_SQL,
    PLAN_SQL,
    UPSERT_SQL,
    plan_hours,
    upsert_hours,
)


class _PublishFakeConn:
    def __init__(
        self,
        *,
        active_symbols: list[dict[str, Any]],
        progress_rows: list[dict[str, Any]],
        lock_ok: bool = True,
        hourly_counts: tuple[int, int] = (570_000, 570_000),
        in_txn: bool = False,
        comp_job: dict[str, Any] | None = None,
    ) -> None:
        self.active_symbols = active_symbols
        self.progress_rows = progress_rows
        self.lock_ok = lock_ok
        self.hourly_counts = hourly_counts
        self._in_txn = in_txn
        self.comp_job = dict(comp_job) if comp_job is not None else None
        self.txn_count = 0
        self.calls: list[tuple[str, tuple[Any, ...], bool]] = []

    def is_in_transaction(self) -> bool:
        return self._in_txn

    @asynccontextmanager
    async def transaction(self, readonly: bool = False):
        self.txn_count += 1
        self._in_txn = True
        try:
            yield self
        finally:
            self._in_txn = False

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append((sql, args, self._in_txn))
        if (
            "public.alter_job(" in sql
            and "scheduled => true" in sql
            and self.comp_job is not None
        ):
            self.comp_job["scheduled"] = True
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.calls.append((sql, args, self._in_txn))
        if "to_regclass(" in sql:
            return "bn.ok"
        if "pg_try_advisory_xact_lock" in sql:
            return self.lock_ok
        return None

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.calls.append((sql, args, self._in_txn))
        if "timescaledb_information.jobs" in sql:
            return dict(self.comp_job) if self.comp_job is not None else None
        if "INSERT INTO feature_hourly" in sql:
            return {"rows": self.hourly_counts[0], "written": self.hourly_counts[1]}
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, args, self._in_txn))
        if "FROM public.bn_symbols" in sql:
            return list(self.active_symbols)
        if "FROM bn.history_progress" in sql:
            return list(self.progress_rows)
        return []


class _PublishFakePool:
    def __init__(self, conn: _PublishFakeConn) -> None:
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


def test_no_binance_image_only_imports_and_no_okx_sql():
    import subprocess

    code = (
        "import sys, backend.binance.history_publish; "
        "bad = {'backend.binance.main', 'backend.binance.refill', "
        "'backend.binance.ingest', 'backend.binance.rest', "
        "'backend.binance.feeds', 'cryptofeed'} & set(sys.modules); "
        "assert not bad, f'unexpected imports: {sorted(bad)}'"
    )
    res = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert res.returncode == 0, res.stderr or res.stdout
    assert "okx" not in _ARCHIVE_HOURLY_UPSERT_SQL.lower()
    assert "okx" not in BN_UPSERT_SQL.lower()


async def test_verify_publish_readiness_refuses_missing_pending_and_error():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "binance_symbol": "ETHUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        },
        {
            "symbol": "NEW-USDT-SWAP",
            "binance_symbol": "NEWUSDT",
            "onboard_at": LIVE_MINUTE_START,
        },
    ]
    progress = [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 20),
            "state": "done",
            "source_files": json.dumps(
                {"klines": "BTCUSDT-1m-2026-12-20.zip", "metrics": None}
            ),
            "error": None,
        },
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 21),
            "state": "pending",
            "source_files": "{}",
            "error": None,
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "day": date(2026, 12, 20),
            "state": "error",
            "source_files": "{}",
            "error": "corrupt zip",
        },
        # ETH-USDT-SWAP 2026-12-21 missing completely;
        # NEW-USDT-SWAP has no rows at all but onboard_at == LIVE_MINUTE_START (ready!).
    ]
    conn = _PublishFakeConn(active_symbols=symbols, progress_rows=progress)
    pool = _PublishFakePool(conn)

    readiness = await verify_publish_readiness(
        pool, since=date(2026, 12, 20), until=date(2026, 12, 21)
    )
    assert readiness["ready"] is False
    assert readiness["total_symbols"] == 3
    assert readiness["total_pairs"] == 6
    assert readiness["done_count"] == 1
    assert readiness["not_listed_yet_count"] == 2
    assert readiness["unready_count"] == 3
    assert readiness["unready"] == [
        {
            "symbol": "ETH-USDT-SWAP",
            "day": "2026-12-20",
            "state": "error",
            "error": "corrupt zip",
        },
        {"symbol": "BTC-USDT-SWAP", "day": "2026-12-21", "state": "pending"},
        {"symbol": "ETH-USDT-SWAP", "day": "2026-12-21", "state": "missing"},
    ]
    assert readiness["missing_binance_files"] == [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": "2026-12-20",
            "dataset": "metrics",
            "file": "BTCUSDT-metrics-2026-12-20.zip",
        }
    ]
    assert readiness["start"] == "2026-12-20T00:00:00+00:00"
    assert readiness["end"] == LIVE_HOURLY_START.isoformat()

    # dry_run=True returns readiness summary without opening a write transaction
    dry = await publish_history(
        pool, since=date(2026, 12, 20), until=date(2026, 12, 21), dry_run=True
    )
    assert dry["phase"] == "publish"
    assert dry["dry_run"] is True
    assert dry["ready"] is False
    assert conn.txn_count == 0
    assert not any("INSERT INTO feature_hourly" in s for s, _, _ in conn.calls)

    # dry_run=False refuses with RuntimeError naming count and sample pairs
    with pytest.raises(RuntimeError, match="3 unready coin-days") as exc_info:
        await publish_history(
            pool, since=date(2026, 12, 20), until=date(2026, 12, 21), dry_run=False
        )
    msg = str(exc_info.value)
    assert "ETH-USDT-SWAP@2026-12-20(error)" in msg
    assert "BTC-USDT-SWAP@2026-12-21(pending)" in msg
    assert "ETH-USDT-SWAP@2026-12-21(missing)" in msg
    assert conn.txn_count == 0


async def test_publish_history_one_txn_under_lock_then_outside_txn_cagg_and_analyze():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        },
        {
            "symbol": "LATE-USDT-SWAP",
            "binance_symbol": "LATEUSDT",
            "onboard_at": datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        },
    ]
    # Full range 2026-11-05 .. 2026-12-21 (47 days, 1113 hours)
    all_days = [
        date(2026, 11, 5) + (date(2026, 11, 6) - date(2026, 11, 5)) * i
        for i in range(47)
    ]
    progress: list[dict[str, Any]] = []
    for d in all_days:
        btc_sf: dict[str, Any] = {"klines": "ok.zip", "metrics": "m.zip"}
        if d == date(2026, 11, 5):
            btc_sf["fundingRate"] = None
        if d == date(2026, 12, 21):
            btc_sf["metrics"] = None
        progress.append(
            {
                "symbol": "BTC-USDT-SWAP",
                "day": d,
                "state": "done",
                "source_files": btc_sf,
                "error": None,
            }
        )
        if d >= date(2026, 12, 1):
            progress.append(
                {
                    "symbol": "LATE-USDT-SWAP",
                    "day": d,
                    "state": "done",
                    "source_files": {"klines": "ok.zip"},
                    "error": None,
                }
            )
        elif d == date(2026, 11, 30):
            # Explicitly done not_listed_yet (Nov 5..29 absent, covered by onboard_at)
            progress.append(
                {
                    "symbol": "LATE-USDT-SWAP",
                    "day": d,
                    "state": "done",
                    "source_files": {"not_listed_yet": True},
                    "error": None,
                }
            )

    conn = _PublishFakeConn(
        active_symbols=symbols,
        progress_rows=progress,
        hourly_counts=(2226, 2000),
    )
    pool = _PublishFakePool(conn)

    # 1) dry_run=True succeeds without writes
    dry = await publish_history(pool, dry_run=True)
    assert dry["phase"] == "publish"
    assert dry["dry_run"] is True
    assert dry["ready"] is True
    assert dry["not_listed_yet_count"] == 26  # Nov 5 .. Nov 30 inclusive
    assert dry["missing_binance_files"] == [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": "2026-11-05",
            "dataset": "fundingRate",
            "file": "BTCUSDT-fundingRate-2026-11.zip",
        },
        {
            "symbol": "BTC-USDT-SWAP",
            "day": "2026-12-21",
            "dataset": "metrics",
            "file": "BTCUSDT-metrics-2026-12-21.zip",
        },
    ]
    assert conn.txn_count == 0

    # 2) dry_run=False: ONE hourly txn under lock, then cagg + ANALYZE outside txn
    conn.calls.clear()
    res = await publish_history(pool, dry_run=False)
    assert res["phase"] == "publish"
    assert res["dry_run"] is False
    assert res["ready"] is True
    assert res["hours"] == 1113
    assert res["rows"] == 2226
    assert res["rows_written"] == 2000
    assert res["rows_unchanged"] == 226
    assert res["errors"] == 0
    assert res["hours_txn_seconds"] >= 0.0
    assert res["cagg_refresh_seconds"] >= 0.0
    assert res["analyze_seconds"] >= 0.0
    assert conn.txn_count == 1

    expected_start = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)
    expected_end = LIVE_HOURLY_START

    # Check exact inside-transaction SQL calls
    txn_calls = [(s, a) for s, a, in_tx in conn.calls if in_tx]
    assert ("SELECT pg_try_advisory_xact_lock($1)", (BN_HOURLY_LOCK,)) in txn_calls
    assert ("SET LOCAL search_path TO bn, public", ()) in txn_calls
    assert (PUBLISH_LOCK_TIMEOUT_SQL, ()) in txn_calls
    assert (PUBLISH_STATEMENT_TIMEOUT_SQL, ()) in txn_calls
    upsert_calls = [(s, a) for s, a in txn_calls if "INSERT INTO feature_hourly" in s]
    assert len(upsert_calls) == 1
    assert upsert_calls[0] == (
        _ARCHIVE_HOURLY_UPSERT_SQL,
        (expected_start, expected_end),
    )

    # Check post-commit calls run OUTSIDE any transaction and strictly after upsert
    upsert_idx = next(
        i for i, (s, _, _) in enumerate(conn.calls) if "INSERT INTO feature_hourly" in s
    )
    post_calls = conn.calls[upsert_idx + 1 :]
    assert all(in_tx is False for _, _, in_tx in post_calls)
    assert [s for s, _, _ in post_calls] == [
        "CALL public.refresh_continuous_aggregate("
        "'bn.market_features_status_1h', $1::timestamptz, $2::timestamptz)",
        "ANALYZE bn.market_features_1m",
        "ANALYZE bn.feature_hourly",
    ]
    assert post_calls[0][1] == (expected_start, expected_end)


async def test_publish_history_lock_busy_and_active_txn_guard():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": None,
        }
    ]
    progress = [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 20),
            "state": "done",
            "source_files": {"klines": "k.zip"},
            "error": None,
        }
    ]

    # 1) Busy BN_HOURLY_LOCK raises without writing or refreshing cagg
    conn_busy = _PublishFakeConn(
        active_symbols=symbols, progress_rows=progress, lock_ok=False
    )
    with pytest.raises(RuntimeError, match="BN_HOURLY_LOCK busy"):
        await publish_history(
            _PublishFakePool(conn_busy),
            since=date(2026, 12, 20),
            until=date(2026, 12, 20),
        )
    assert not any("INSERT INTO feature_hourly" in s for s, _, _ in conn_busy.calls)
    assert not any("refresh_continuous_aggregate" in s for s, _, _ in conn_busy.calls)

    # 2) Passing a connection already in a transaction refuses cagg refresh inside txn
    conn_intx = _PublishFakeConn(
        active_symbols=symbols, progress_rows=progress, in_txn=True
    )
    with pytest.raises(RuntimeError, match="outside a transaction"):
        await publish_history(
            conn_intx, since=date(2026, 12, 20), until=date(2026, 12, 20)
        )
    assert not any("refresh_continuous_aggregate" in s for s, _, _ in conn_intx.calls)


async def test_hourly_null_uncollected_liq_for_bn_and_okx_bit_identical():
    # 1) OKX/public SQL stays bit-identical without bool_or / NOT_COLLECTED
    assert "NOT_COLLECTED" not in AGGREGATE_SQL
    assert "NOT_COLLECTED" not in UPSERT_SQL
    assert "NOT_COLLECTED" not in PLAN_SQL
    assert (
        "coalesce(sum(long_liq_usd ORDER BY time), 0) AS long_liq_usd" in AGGREGATE_SQL
    )
    assert (
        "coalesce(sum(short_liq_usd ORDER BY time), 0) AS short_liq_usd"
        in AGGREGATE_SQL
    )
    assert "sum(liq_count) AS liq_count" in AGGREGATE_SQL

    # 2) BN SQL sets all 3 liq fields NULL when bool_or(liq_status='NOT_COLLECTED')
    for expected in (
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::double precision "
        "ELSE coalesce(sum(long_liq_usd ORDER BY time), 0) END AS long_liq_usd",
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::double precision "
        "ELSE coalesce(sum(short_liq_usd ORDER BY time), 0) END AS short_liq_usd",
        "CASE WHEN bool_or(liq_status = 'NOT_COLLECTED') "
        "THEN NULL::bigint "
        "ELSE sum(liq_count) END AS liq_count",
    ):
        assert expected in BN_AGGREGATE_SQL
        assert expected in BN_UPSERT_SQL
        assert expected in BN_PLAN_SQL

    # 3) upsert_hours & plan_hours dispatch based on null_uncollected_liq flag
    start = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
    end = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)

    class _SimpleConn:
        def __init__(self) -> None:
            self.sqls: list[str] = []

        def is_in_transaction(self) -> bool:
            return False

        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            yield self

        async def execute(self, sql: str, *args: Any) -> None:
            self.sqls.append(sql)

        async def fetchrow(self, sql: str, *args: Any) -> dict[str, int]:
            self.sqls.append(sql)
            return {"rows": 2, "written": 1, "would_write": 1}

    c_okx = _SimpleConn()
    await upsert_hours(c_okx, start, end)
    assert c_okx.sqls[-1] == UPSERT_SQL
    await plan_hours(c_okx, start, end)
    assert c_okx.sqls[-1] == PLAN_SQL

    c_bn = _SimpleConn()
    await upsert_hours(c_bn, start, end, null_uncollected_liq=True)
    assert c_bn.sqls[-1] == BN_UPSERT_SQL
    await plan_hours(c_bn, start, end, null_uncollected_liq=True)
    assert c_bn.sqls[-1] == BN_PLAN_SQL

    # 4) features_main.run_hourly executes BN_UPSERT_SQL (not OKX UPSERT_SQL)
    conn_fm = _PublishFakeConn(
        active_symbols=[], progress_rows=[], hourly_counts=(4, 2)
    )
    now = datetime(2026, 12, 21, 11, 15, tzinfo=timezone.utc)
    res = await features_main.run_hourly(_PublishFakePool(conn_fm), now)
    assert res == {"hours": 2, "rows": 4, "rows_written": 2, "rows_unchanged": 2}
    executed_upserts = [
        s for s, _, _ in conn_fm.calls if "INSERT INTO feature_hourly" in s
    ]
    assert executed_upserts == [BN_UPSERT_SQL]


async def test_verify_publish_readiness_ignores_december_rest_funding_none():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "binance_symbol": "ETHUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        },
    ]
    progress = [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 15),
            "state": "done",
            "source_files": {
                "klines": "BTCUSDT-1m-2026-12-15.zip",
                "metrics": "BTCUSDT-metrics-2026-12-15.zip",
                "fundingRate": None,
                "fundingRate_rest": True,
            },
            "error": None,
        },
        {
            "symbol": "ETH-USDT-SWAP",
            "day": date(2026, 12, 15),
            "state": "done",
            "source_files": {
                "klines": "ETHUSDT-1m-2026-12-15.zip",
                "metrics": "ETHUSDT-metrics-2026-12-15.zip",
                "fundingRate": None,
            },
            "error": None,
        },
    ]
    conn = _PublishFakeConn(active_symbols=symbols, progress_rows=progress)
    res = await verify_publish_readiness(
        conn, since=date(2026, 12, 15), until=date(2026, 12, 15)
    )
    assert res["ready"] is True
    assert res["missing_binance_files"] == [
        {
            "symbol": "ETH-USDT-SWAP",
            "day": "2026-12-15",
            "dataset": "fundingRate",
            "file": "ETHUSDT-fundingRate-2026-12.zip",
        }
    ]


async def test_publish_history_enables_paused_compression_job_first():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        }
    ]
    progress = [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 20),
            "state": "done",
            "source_files": {"klines": "k.zip"},
            "error": None,
        }
    ]
    conn = _PublishFakeConn(
        active_symbols=symbols,
        progress_rows=progress,
        hourly_counts=(24, 24),
        comp_job={"job_id": 91, "scheduled": False},
    )
    pool = _PublishFakePool(conn)

    # dry_run does NOT modify policy_compression
    dry = await publish_history(
        pool, since=date(2026, 12, 20), until=date(2026, 12, 20), dry_run=True
    )
    assert dry["ready"] is True
    assert conn.comp_job["scheduled"] is False

    # Real publish calls ensure_compression_enabled FIRST, before Step A upsert
    conn.calls.clear()
    res = await publish_history(
        pool, since=date(2026, 12, 20), until=date(2026, 12, 20), dry_run=False
    )
    assert res["errors"] == 0
    assert conn.comp_job["scheduled"] is True
    alter_idx = next(
        i for i, (s, a, _) in enumerate(conn.calls) if "public.alter_job(" in s
    )
    lock_idx = next(
        i for i, (s, _, _) in enumerate(conn.calls) if "pg_try_advisory_xact_lock" in s
    )
    assert alter_idx < lock_idx
    assert conn.calls[alter_idx][1] == (91,)


async def test_publish_history_refuses_symbols_unless_dry_run():
    symbols = [
        {
            "symbol": "BTC-USDT-SWAP",
            "binance_symbol": "BTCUSDT",
            "onboard_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        }
    ]
    progress = [
        {
            "symbol": "BTC-USDT-SWAP",
            "day": date(2026, 12, 20),
            "state": "done",
            "source_files": {"klines": "k.zip"},
            "error": None,
        }
    ]
    conn = _PublishFakeConn(active_symbols=symbols, progress_rows=progress)
    pool = _PublishFakePool(conn)

    # Real publish with symbols subset is refused immediately with zero DB calls.
    with pytest.raises(RuntimeError, match="--symbols is only allowed with --dry-run"):
        await publish_history(
            pool,
            since=date(2026, 12, 20),
            until=date(2026, 12, 20),
            symbols=["BTC-USDT-SWAP"],
            dry_run=False,
        )
    assert conn.calls == []
    assert conn.txn_count == 0

    # Dry-run with symbols subset is still allowed for readiness checks.
    dry = await publish_history(
        pool,
        since=date(2026, 12, 20),
        until=date(2026, 12, 20),
        symbols=["BTC-USDT-SWAP"],
        dry_run=True,
    )
    assert dry["ready"] is True
    assert dry["dry_run"] is True
    assert conn.txn_count == 0

"""Pure unit tests for Step S6 Binance archive history runner & hourly rollup."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import multiprocessing
import os
import signal
import subprocess
import sys
import zipfile
from collections import namedtuple
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from backend.binance import history as hist
from backend.binance.features import (
    ALL_COLUMNS,
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
    VALUE_COLUMNS,
)
from backend.binance.history import (
    _ARCHIVE_COPY_UPSERT_SQL,
    _ARCHIVE_HOURLY_UPSERT_SQL,
    MIN_FREE_DISK_BYTES,
    build_parser,
    check_operational_guards,
    compress_day_chunks,
    copy_archive_rows,
    decompress_day_chunks,
    ensure_compression_enabled,
    iter_days_newest_first,
    pause_compression_job,
    resume_compression_job,
    run_history,
    upsert_archive_day_hours,
)
from backend.binance.history_sources import ArchiveDownloader
from backend.features.hourly import (
    LOCK_TIMEOUT_SQL,
    STATEMENT_TIMEOUT_SQL,
    TOP_POSITION_START,
)
from backend.features.hourly import VALUE_COLUMNS as HOURLY_VALUE_COLUMNS

_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])


class _FakeConn:
    def __init__(
        self,
        *,
        comp_job: dict[str, Any] | None = None,
        lock_ok: bool = True,
        active_symbols: list[dict[str, Any]] | None = None,
        done_pairs: list[dict[str, Any]] | None = None,
        hourly_counts: tuple[int, int] = (24, 24),
        chunk_count: int = 1,
        fail_on_substr: str | None = None,
    ) -> None:
        self.comp_job = (
            comp_job if comp_job is not None else {"job_id": 77, "scheduled": True}
        )
        self.lock_ok = lock_ok
        self.active_symbols = active_symbols or [
            {"symbol": "BTC-USDT-SWAP", "binance_symbol": "BTCUSDT", "onboard_at": None}
        ]
        self.done_pairs = done_pairs or []
        self.hourly_counts = hourly_counts
        self.chunk_count = chunk_count
        self.fail_on_substr = fail_on_substr
        self._in_txn = False
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.copied: list[tuple[str, list[tuple[Any, ...]], tuple[str, ...]]] = []
        self.progress: list[tuple[Any, ...]] = []

    def is_in_transaction(self) -> bool:
        return self._in_txn

    @asynccontextmanager
    async def transaction(self, readonly: bool = False):
        self._in_txn = True
        try:
            yield self
        finally:
            self._in_txn = False

    def _maybe_fail(self, sql: str) -> None:
        if self.fail_on_substr and self.fail_on_substr in sql:
            raise RuntimeError(f"injected failure on {self.fail_on_substr}")

    async def execute(self, sql: str, *args: Any) -> str:
        self._maybe_fail(sql)
        self.executed.append((sql, args))
        if "alter_job($1, scheduled => false)" in sql and self.comp_job is not None:
            self.comp_job["scheduled"] = False
        elif "alter_job($1, scheduled => true)" in sql and self.comp_job is not None:
            self.comp_job["scheduled"] = True
        elif "INSERT INTO bn.history_progress" in sql:
            self.progress.append(args)
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self._maybe_fail(sql)
        self.executed.append((sql, args))
        if "to_regclass(" in sql:
            return "bn.ok"
        if "pg_try_advisory_xact_lock" in sql:
            return self.lock_ok
        if "INSERT INTO bn.market_features_1m" in sql:
            return len(self.copied[-1][1]) if self.copied else 0
        return None

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self._maybe_fail(sql)
        self.executed.append((sql, args))
        if "timescaledb_information.jobs" in sql:
            return dict(self.comp_job) if self.comp_job is not None else None
        if "INSERT INTO feature_hourly" in sql:
            return {"rows": self.hourly_counts[0], "written": self.hourly_counts[1]}
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self._maybe_fail(sql)
        self.executed.append((sql, args))
        if "FROM public.bn_symbols" in sql:
            return list(self.active_symbols)
        if "FROM bn.history_progress" in sql:
            return list(self.done_pairs)
        if "show_chunks(" in sql:
            return [{"chunk": f"_hyper_1_{i}"} for i in range(self.chunk_count)]
        return []

    async def copy_records_to_table(
        self,
        table_name: str,
        *,
        records: list[tuple[Any, ...]],
        columns: tuple[str, ...],
    ) -> None:
        self.copied.append((table_name, list(records), tuple(columns)))


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


class _FakeRedis:
    def __init__(
        self,
        statuses: list[dict[str, Any] | None],
        *,
        collector_pttl: int | None = 55_000,
        collector_raw: str | None = '{"owner": true}',
    ) -> None:
        self._statuses = list(statuses)
        self._idx = 0
        self._collector_pttl = collector_pttl
        self._collector_raw = collector_raw

    def connection(self):
        parent = self

        class _C:
            async def get(self, key: str) -> str | None:
                if key == hist.COLLECTOR_STATUS_KEY:
                    return parent._collector_raw
                val = (
                    parent._statuses[parent._idx]
                    if parent._idx < len(parent._statuses)
                    else parent._statuses[-1]
                )
                parent._idx += 1
                return json.dumps(val) if val is not None else None

            async def pttl(self, key: str) -> int:
                if key == hist.COLLECTOR_STATUS_KEY:
                    return (
                        -2 if parent._collector_pttl is None else parent._collector_pttl
                    )
                return -2

        return _C()


def _zip_csv(filename: str, csv_text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, csv_text)
    return buf.getvalue()


def test_no_binance_image_only_imports_and_no_okx_sql():
    import subprocess

    code = (
        "import sys, backend.binance.history; "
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
    assert "okx" not in _ARCHIVE_COPY_UPSERT_SQL.lower()
    assert "$1::timestamptz" in hist._CHUNK_SQL
    assert "$2::timestamptz" in hist._CHUNK_SQL


def test_iter_days_newest_first_ordering():
    days = iter_days_newest_first(date(2026, 11, 5), date(2026, 12, 20))
    assert days[0] == date(2026, 12, 20)
    assert days[-1] == date(2026, 11, 5)
    assert len(days) == 46
    assert all(days[i] - days[i + 1] == timedelta(days=1) for i in range(len(days) - 1))
    assert iter_days_newest_first(date(2026, 12, 20), date(2026, 12, 20)) == [
        date(2026, 12, 20)
    ]
    assert iter_days_newest_first(date(2026, 12, 21), date(2026, 12, 20)) == []


def test_cli_parser_flags():
    default_args = build_parser().parse_args([])
    assert default_args.phase == "minutes"
    args = build_parser().parse_args(
        [
            "--phase",
            "minutes",
            "--since",
            "2026-11-05",
            "--until",
            "2026-12-20",
            "--symbols",
            "BTC-USDT-SWAP,ETH-USDT-SWAP",
            "--work-dir",
            "/data/hist",
            "--workers",
            "3",
            "--dry-run",
            "--coverage",
            "--spot-audit",
            "200",
            "--overlap",
        ]
    )
    assert args.since == date(2026, 11, 5)
    assert args.until == date(2026, 12, 20)
    assert args.symbols == "BTC-USDT-SWAP,ETH-USDT-SWAP"
    assert args.work_dir == Path("/data/hist")
    assert args.workers == 3
    assert args.dry_run is True
    assert args.coverage is True
    assert args.spot_audit == 200
    assert args.overlap is True


def test_check_operational_guards_disk_and_slow_streak(monkeypatch, tmp_path):
    # 1) Disk < 60 GB stops immediately regardless of fast tick
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 141 * 1024**3, MIN_FREE_DISK_BYTES - 1),
    )
    ok, streak, reason = check_operational_guards(
        tmp_path, {"seconds_per_tick": 5.0}, 0
    )
    assert ok is False
    assert streak == 0
    assert reason is not None and "low_disk" in reason

    # 2) Disk >= 60 GB: slow tick > 30s once continues (streak=1), twice stops
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    ok1, s1, r1 = check_operational_guards(tmp_path, {"seconds_per_tick": 31.5}, 0)
    assert (ok1, s1, r1) == (True, 1, None)

    ok2, s2, r2 = check_operational_guards(tmp_path, {"seconds_per_tick": 32.0}, s1)
    assert ok2 is False
    assert s2 == 2
    assert r2 is not None and "slow_bn_features_tick" in r2

    # 3) Fast tick (<= 30.0s) or missing status resets streak to 0
    ok3, s3, r3 = check_operational_guards(tmp_path, {"seconds_per_tick": 30.0}, s1)
    assert (ok3, s3, r3) == (True, 0, None)

    ok4, s4, r4 = check_operational_guards(tmp_path, None, 1)
    assert (ok4, s4, r4) == (True, 0, None)

    # 4) Stale or missing collector status (> 60s) stops immediately
    ok5, s5, r5 = check_operational_guards(
        tmp_path, {"seconds_per_tick": 5.0}, 0, collector_age_seconds=61.0
    )
    assert ok5 is False and s5 == 0 and r5 is not None
    assert "collector_status_stale" in r5

    ok6, s6, r6 = check_operational_guards(
        tmp_path, {"seconds_per_tick": 5.0}, 0, collector_age_seconds=None
    )
    assert ok6 is False and s6 == 0 and r6 is not None
    assert "collector_status_stale:missing" in r6


def test_archive_hourly_upsert_sql_derived_single_pass_null_liq_no_okx():
    sql = _ARCHIVE_HOURLY_UPSERT_SQL
    assert "NULL::double precision AS long_liq_usd" in sql
    assert "NULL::double precision AS short_liq_usd" in sql
    assert "NULL::bigint AS liq_count" in sql
    assert "coalesce(sum(long_liq_usd" not in sql
    assert "coalesce(sum(short_liq_usd" not in sql
    assert TOP_POSITION_START.isoformat() not in sql
    assert "2026-12-13" not in sql
    assert "coalesce(EXCLUDED.top_position_ls_last" not in sql
    assert "ON CONFLICT (hour, symbol) DO UPDATE SET" in sql
    for col in HOURLY_VALUE_COLUMNS:
        assert f"feature_hourly.{col} IS DISTINCT FROM EXCLUDED.{col}" in sql


async def test_upsert_archive_day_hours_bounds_and_lock():
    # 1) 2026-12-20: full 24h window [2026-12-20 00:00, 2026-12-21 00:00)
    conn = _FakeConn(hourly_counts=(48, 48))
    pool = _FakePool(conn)
    res = await upsert_archive_day_hours(pool, date(2026, 12, 20))
    assert res == {"hours": 24, "rows": 48, "rows_written": 48, "rows_unchanged": 0}
    sqls = [s for s, _ in conn.executed]
    assert any(
        "pg_try_advisory_xact_lock($1)" in s and a == (BN_HOURLY_LOCK,)
        for s, a in conn.executed
    )
    assert "SET LOCAL search_path TO bn, public" in sqls
    assert LOCK_TIMEOUT_SQL in sqls
    assert STATEMENT_TIMEOUT_SQL in sqls
    upsert_args = next(a for s, a in conn.executed if "INSERT INTO feature_hourly" in s)
    assert upsert_args == (
        datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc),
    )

    # 2) 2026-12-21: capped at LIVE_HOURLY_START (09:00 UTC) -> 9h (incl. 08:00 split)
    conn21 = _FakeConn(hourly_counts=(18, 9))
    res21 = await upsert_archive_day_hours(_FakePool(conn21), date(2026, 12, 21))
    assert res21 == {"hours": 9, "rows": 18, "rows_written": 9, "rows_unchanged": 9}
    args21 = next(a for s, a in conn21.executed if "INSERT INTO feature_hourly" in s)
    assert args21 == (
        datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc),
        LIVE_HOURLY_START,
    )

    # 3) >= 2026-12-22: pure no-op without touching DB
    conn22 = _FakeConn()
    res22 = await upsert_archive_day_hours(_FakePool(conn22), date(2026, 12, 22))
    assert res22 == {"hours": 0, "rows": 0, "rows_written": 0, "rows_unchanged": 0}
    assert conn22.executed == []

    # 4) Lock busy raises RuntimeError
    with pytest.raises(RuntimeError, match="BN_HOURLY_LOCK"):
        await upsert_archive_day_hours(
            _FakePool(_FakeConn(lock_ok=False)), date(2026, 12, 20)
        )


def test_copy_archive_rows_sql_guards():
    sql = _ARCHIVE_COPY_UPSERT_SQL
    assert "WHERE time < $1 AND data_source = 'archive'" in sql
    assert "WHERE bn.market_features_1m.time < $1" in sql
    assert "AND bn.market_features_1m.data_source = 'archive'" in sql
    assert (
        "revision_count = coalesce(bn.market_features_1m.revision_count, 0) + 1" in sql
    )
    for col in VALUE_COLUMNS:
        assert f"bn.market_features_1m.{col} IS DISTINCT FROM EXCLUDED.{col}" in sql


async def test_copy_archive_rows_uses_temp_table_and_live_minute_start():
    conn = _FakeConn()
    assert await copy_archive_rows(conn, []) == 0
    assert conn.executed == []

    sample = {c: None for c in ALL_COLUMNS}
    sample["time"] = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    sample["symbol"] = "BTC-USDT-SWAP"
    sample["data_source"] = "archive"
    sample["coverage"] = 1.0
    sample["quality"] = 1.0
    sample["age_seconds"] = 0
    sample["source_flags"] = 1
    sample["is_final"] = True
    sample["revision_count"] = 0

    written = await copy_archive_rows(conn, [sample])
    assert written == 1
    assert len(conn.copied) == 1
    tbl, recs, cols = conn.copied[0]
    assert tbl == "_bn_hist_stage"
    assert cols == ALL_COLUMNS
    assert len(recs) == 1
    sqls = [s for s, _ in conn.executed]
    assert LOCK_TIMEOUT_SQL in sqls
    assert hist.ARCHIVE_STATEMENT_TIMEOUT_SQL in sqls
    assert any(
        "CREATE TEMP TABLE" in s and "ON COMMIT DROP" in s for s, _ in conn.executed
    )
    upsert_args = next(
        a for s, a in conn.executed if "INSERT INTO bn.market_features_1m" in s
    )
    assert upsert_args == (LIVE_MINUTE_START,)


async def test_dry_run_plans_newest_first_without_writing(tmp_path):
    conn = _FakeConn(
        active_symbols=[
            {
                "symbol": "BTC-USDT-SWAP",
                "binance_symbol": "BTCUSDT",
                "onboard_at": None,
            },
            {
                "symbol": "ETH-USDT-SWAP",
                "binance_symbol": "ETHUSDT",
                "onboard_at": None,
            },
        ],
        done_pairs=[{"symbol": "BTC-USDT-SWAP", "day": date(2026, 12, 20)}],
    )
    res = await run_history(
        _FakePool(conn),
        since=date(2026, 12, 19),
        until=date(2026, 12, 20),
        work_dir=tmp_path,
        dry_run=True,
    )
    assert res == {
        "phase": "minutes",
        "dry_run": True,
        "days": ["2026-12-20", "2026-12-19"],
        "total_symbols": 2,
        "pending_pairs": 3,
        "done_pairs": 1,
        "stopped_reason": None,
    }
    assert conn.copied == []
    assert conn.progress == []
    assert not any(
        any(tok in s for tok in ("alter_job", "show_chunks", "INSERT", "UPDATE"))
        for s, _ in conn.executed
    )


async def test_compression_pause_resume_guaranteed_on_exception(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    # Startup recovers a previously crashed/paused job, pauses it, then fails mid-day,
    # and STILL resumes scheduled => true in finally!
    conn = _FakeConn(
        comp_job={"job_id": 99, "scheduled": False},
        fail_on_substr="public.compress_chunk(",
    )

    async def _noop_coin(meta, day):
        return 10, {"klines": "x.zip"}

    with pytest.raises(RuntimeError, match="injected failure"):
        await run_history(
            _FakePool(conn),
            since=date(2026, 12, 20),
            until=date(2026, 12, 20),
            work_dir=tmp_path,
            workers=1,
            process_coin_day=_noop_coin,
        )

    alter_calls = [(s, a) for s, a in conn.executed if "public.alter_job(" in s]
    assert alter_calls == [
        ("SELECT public.alter_job($1, scheduled => true)", (99,)),  # startup recovery
        ("SELECT public.alter_job($1, scheduled => false)", (99,)),  # pause
        ("SELECT public.alter_job($1, scheduled => true)", (99,)),  # finally resume!
    ]
    assert conn.comp_job["scheduled"] is True


async def test_compression_helpers_and_no_compress_on_live_day(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    conn = _FakeConn(comp_job={"job_id": 55, "scheduled": True})
    assert await ensure_compression_enabled(conn) == 55
    assert await pause_compression_job(conn) == 55
    assert conn.comp_job["scheduled"] is False
    assert await decompress_day_chunks(conn, date(2026, 12, 19)) == 1
    assert await compress_day_chunks(conn, date(2026, 12, 19)) == 1
    await resume_compression_job(conn, 55)
    assert conn.comp_job["scheduled"] is True

    # Live day 2026-12-21 must NOT be compressed by run_history, while 2026-12-20 IS.
    conn2 = _FakeConn(comp_job={"job_id": 55, "scheduled": True})
    seen_days: list[date] = []

    async def _coin(meta, day):
        seen_days.append(day)
        return 5, {"klines": f"{day}.zip"}

    res = await run_history(
        _FakePool(conn2),
        since=date(2026, 12, 20),
        until=date(2026, 12, 21),
        work_dir=tmp_path,
        workers=1,
        process_coin_day=_coin,
    )
    assert seen_days == [date(2026, 12, 21), date(2026, 12, 20)]
    assert res["phase"] == "minutes"
    assert res["hours_written"] == 0
    assert res["days_processed"] == ["2026-12-21", "2026-12-20"]
    # Minutes phase NEVER writes feature_hourly and NEVER touches live 12-21 chunk!
    assert not any("INSERT INTO feature_hourly" in s for s, _ in conn2.executed)
    decompress_calls = [a for s, a in conn2.executed if "public.decompress_chunk(" in s]
    compress_calls = [a for s, a in conn2.executed if "public.compress_chunk(" in s]
    assert len(decompress_calls) == 1
    assert decompress_calls[0][0].date() == date(2026, 12, 21)  # end of 2026-12-20
    assert len(compress_calls) == 1
    assert compress_calls[0][0].date() == date(2026, 12, 21)  # end of 2026-12-20
    # Chunk decompress/compress set lock_timeout + 300s statement_timeout.
    sqls2 = [s for s, _ in conn2.executed]
    assert sqls2.count(hist.CHUNK_STATEMENT_TIMEOUT_SQL) == 2
    assert sqls2.count(hist.LOCK_TIMEOUT_SQL) >= 2


async def test_run_history_stops_on_two_slow_ticks_and_resumes_compression(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    conn = _FakeConn(comp_job={"job_id": 42, "scheduled": True})
    redis = _FakeRedis([{"seconds_per_tick": 35.0}, {"seconds_per_tick": 36.0}])
    processed: list[date] = []

    async def _coin(meta, day):
        processed.append(day)
        return 1, {"klines": "k.zip"}

    res = await run_history(
        _FakePool(conn),
        since=date(2026, 12, 18),
        until=date(2026, 12, 20),
        work_dir=tmp_path,
        workers=1,
        redis=redis,
        process_coin_day=_coin,
    )
    # 1st slow tick on 12-20 continues (streak=1), 2nd slow tick on 12-19 stops!
    assert processed == [date(2026, 12, 20)]
    assert res["stopped_reason"] is not None
    assert "slow_bn_features_tick" in res["stopped_reason"]
    assert conn.comp_job["scheduled"] is True

    # Stale/expired collector:binance:status (> 60s) stops before any day runs
    conn_stale = _FakeConn(comp_job={"job_id": 43, "scheduled": True})
    redis_stale = _FakeRedis(
        [{"seconds_per_tick": 5.0}], collector_pttl=-2, collector_raw=None
    )
    processed_stale: list[date] = []

    async def _coin_stale(meta, day):
        processed_stale.append(day)
        return 1, {"klines": "k.zip"}

    res_stale = await run_history(
        _FakePool(conn_stale),
        since=date(2026, 12, 20),
        until=date(2026, 12, 20),
        work_dir=tmp_path,
        workers=1,
        redis=redis_stale,
        process_coin_day=_coin_stale,
    )
    assert processed_stale == []
    assert res_stale["stopped_reason"] == "collector_status_stale:missing"
    assert conn_stale.comp_job["scheduled"] is True


async def test_run_history_synthetic_zips_no_network_and_cleanup(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    day = date(2026, 12, 20)
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc)
    ms0 = int(t0.timestamp() * 1000)
    kline_zip = _zip_csv(
        "BTCUSDT-1m-2026-12-20.csv",
        f"{ms0},100,101,99,100.5,10,{ms0 + 59999},1005,25,6,603,0\n",
    )
    price_zip = _zip_csv(
        "BTCUSDT-1m-2026-12-20.csv",
        f"{ms0},100.1,100.2,100.0,100.15,{ms0 + 59999},0,0,0,0,0,0\n",
    )
    blobs: dict[str, bytes] = {}
    for suffix, data in (
        ("daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-12-20.zip", kline_zip),
        ("daily/markPriceKlines/BTCUSDT/1m/BTCUSDT-1m-2026-12-20.zip", price_zip),
        ("daily/indexPriceKlines/BTCUSDT/1m/BTCUSDT-1m-2026-12-20.zip", price_zip),
    ):
        url = f"https://data.binance.vision/data/futures/um/{suffix}"
        blobs[url] = data
        blobs[f"{url}.CHECKSUM"] = (
            f"{hashlib.sha256(data).hexdigest()}  f.zip\n".encode()
        )

    async def _fetcher(url: str) -> tuple[int, bytes]:
        return (200, blobs[url]) if url in blobs else (404, b"")

    hist._write_json_atomic(
        tmp_path / hist.FUNDING_REST_FILENAME,
        {
            "fetched_from": "2026-12-01T00:00:00+00:00",
            "fetched_to": "2026-12-21T00:00:00+00:00",
            "complete": True,
            "rows": {},
        },
    )

    conn = _FakeConn()
    async with ArchiveDownloader(tmp_path, fetcher=_fetcher) as dl:
        res = await run_history(
            _FakePool(conn),
            since=day,
            until=day,
            work_dir=tmp_path,
            workers=1,
            downloader=dl,
        )
    assert res["errors"] == 0
    assert res["rows_written"] == 1
    assert len(conn.copied) == 1
    assert list(tmp_path.glob("*.zip")) == []  # cleaned up after day completes
    done_rec = conn.progress[-1]
    assert done_rec[2] == "done"
    src_map = json.loads(done_rec[4])
    assert src_map["klines"] is not None
    assert src_map["metrics"] is None  # 404 recorded as None for coverage_report
    assert src_map["fundingRate_rest"] is True


async def test_run_history_skips_pre_onboard_and_handles_coin_error(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    # 1) Pre-onboard day makes 0 fetches and records done with {} source_files
    fetches: list[str] = []

    async def _fetcher(url: str) -> tuple[int, bytes]:
        fetches.append(url)
        return 404, b""

    conn = _FakeConn(
        active_symbols=[
            {
                "symbol": "NEW-USDT-SWAP",
                "binance_symbol": "NEWUSDT",
                "onboard_at": datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc),
            }
        ]
    )
    async with ArchiveDownloader(tmp_path, fetcher=_fetcher) as dl:
        res = await run_history(
            _FakePool(conn),
            since=date(2026, 12, 10),
            until=date(2026, 12, 10),
            work_dir=tmp_path,
            workers=1,
            downloader=dl,
        )
    assert fetches == []
    assert res["errors"] == 0
    assert res["rows_written"] == 0
    assert conn.progress[-1][2] == "done"
    assert json.loads(conn.progress[-1][4]) == {"not_listed_yet": True}

    # 2) Coin error records state='error', skips compress_chunk, resumes compression job
    conn_err = _FakeConn(comp_job={"job_id": 88, "scheduled": True})

    async def _boom(meta, day):
        raise ValueError("corrupt zip")

    res_err = await run_history(
        _FakePool(conn_err),
        since=date(2026, 12, 20),
        until=date(2026, 12, 20),
        work_dir=tmp_path,
        workers=1,
        process_coin_day=_boom,
    )
    assert res_err["errors"] == 1
    assert conn_err.progress[-1][2] == "error"
    assert "corrupt zip" in (conn_err.progress[-1][5] or "")
    assert not any("public.compress_chunk(" in s for s, _ in conn_err.executed)
    assert conn_err.comp_job["scheduled"] is True


async def test_run_history_december_rest_funding_transition_fail_fast_and_proof(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    day = date(2026, 12, 5)
    d_nov30 = datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc)
    d_dec01 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    d_dec05 = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)

    # Monthly 2026-11 fundingRate zip with 1h gaps.
    nov_fr_lines = ["calc_time,funding_interval_hours,last_funding_rate"]
    for h in range(24):
        ts_ms = int((d_nov30 + timedelta(hours=h)).timestamp() * 1000)
        nov_fr_lines.append(f"{ts_ms},1,0.0001")
    nov_fr_zip = _zip_csv(
        "BARDUSDT-fundingRate-2026-11.csv", "\n".join(nov_fr_lines) + "\n"
    )

    # Daily klines + premium for 2026-12-05 around the 08:00 UTC transition.
    k_lines = []
    p_lines = []
    for m in range(7 * 60 + 55, 8 * 60 + 3):
        ts_ms = int((d_dec05 + timedelta(minutes=m)).timestamp() * 1000)
        k_lines.append(f"{ts_ms},100,101,99,100.5,10,{ts_ms + 59999},1005,25,6,603,0")
    for m in range(3 * 60, 8 * 60 + 3):
        ts_ms = int((d_dec05 + timedelta(minutes=m)).timestamp() * 1000)
        p_lines.append(
            f"{ts_ms},0.0002,0.0002,0.0002,0.0002,0,{ts_ms + 59999},0,0,0,0,0"
        )
    k_zip = _zip_csv("BARDUSDT-1m-2026-12-05.csv", "\n".join(k_lines) + "\n")
    p_zip = _zip_csv("BARDUSDT-1m-2026-12-05.csv", "\n".join(p_lines) + "\n")

    blobs: dict[str, bytes] = {}
    for suffix, data in (
        ("daily/klines/BARDUSDT/1m/BARDUSDT-1m-2026-12-05.zip", k_zip),
        ("daily/premiumIndexKlines/BARDUSDT/1m/BARDUSDT-1m-2026-12-05.zip", p_zip),
        ("monthly/fundingRate/BARDUSDT/BARDUSDT-fundingRate-2026-11.zip", nov_fr_zip),
    ):
        url = f"https://data.binance.vision/data/futures/um/{suffix}"
        blobs[url] = data
        blobs[f"{url}.CHECKSUM"] = (
            f"{hashlib.sha256(data).hexdigest()}  f.zip\n".encode()
        )

    async def _fetcher(url: str) -> tuple[int, bytes]:
        return (200, blobs[url]) if url in blobs else (404, b"")

    rest_times = [d_dec01 + timedelta(hours=h) for h in range(4 * 24 + 5)] + [
        d_dec05 + timedelta(hours=8),
        d_dec05 + timedelta(hours=12),
    ]
    rest_rows = [
        {
            "symbol": "BARDUSDT",
            "fundingTime": int(ts.timestamp() * 1000),
            "fundingRate": "0.0001",
        }
        for ts in rest_times
    ]

    class _MockRestClient:
        def __init__(self) -> None:
            self.calls = 0

        async def funding_rate(self, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            st = kwargs.get("start_time") or 0
            lim = kwargs.get("limit") or 1000
            return [r for r in rest_rows if r["fundingTime"] >= st][:lim]

    active = [
        {"symbol": "BARD-USDT-SWAP", "binance_symbol": "BARDUSDT", "onboard_at": None}
    ]

    # 1) Missing funding-rest.json refuses BEFORE writing any row or progress
    #    and tells the user which --phase funding command to run.
    conn_fail = _FakeConn(active_symbols=active)
    async with ArchiveDownloader(tmp_path / "fail", fetcher=_fetcher) as dl_fail:
        with pytest.raises(RuntimeError, match="--phase funding"):
            await run_history(
                _FakePool(conn_fail),
                since=day,
                until=day,
                work_dir=tmp_path / "fail",
                workers=1,
                downloader=dl_fail,
            )
    assert conn_fail.copied == []
    assert conn_fail.progress == []
    assert conn_fail.comp_job["scheduled"] is True

    # 2) Populate funding-rest.json via --phase funding, then prove minutes and
    #    _recompute_for_proof read ONLY the file with ZERO REST calls!
    ok_dir = tmp_path / "ok"
    rest_client = _MockRestClient()
    ok_redis = _FakeRedis(
        [],
        collector_raw=json.dumps({"used_weight_1m": 120}),
    )

    async def _no_sleep(_sec: float) -> None:
        return None

    f_res = await hist.run_funding_phase(
        work_dir=ok_dir,
        redis=ok_redis,
        client=rest_client,
        start=d_dec01,
        end=datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc),
        sleep=_no_sleep,
    )
    assert f_res["complete"] is True
    assert f_res["pages"] == 1
    assert f_res["coins"] == 1
    assert f_res["rows"] == len(rest_rows)
    assert rest_client.calls == 1

    # Block any accidental REST call during minutes / spot-audit / overlap!
    def _forbid_rest(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("minutes/proof phase must NEVER call Binance REST")

    monkeypatch.setattr(hist.src, "fetch_rest_funding_settlements", _forbid_rest)

    conn_ok = _FakeConn(active_symbols=active)
    async with ArchiveDownloader(ok_dir, fetcher=_fetcher) as dl_ok:
        res = await run_history(
            _FakePool(conn_ok),
            since=day,
            until=day,
            work_dir=ok_dir,
            workers=1,
            downloader=dl_ok,
        )
    assert res["errors"] == 0
    assert res["rows_written"] == 8
    done_rec = conn_ok.progress[-1]
    assert done_rec[2] == "done"
    assert json.loads(done_rec[4])["fundingRate_rest"] is True

    idx_time = ALL_COLUMNS.index("time")
    idx_iv = ALL_COLUMNS.index("funding_interval_hours")
    by_min = {rec[idx_time]: rec[idx_iv] for rec in conn_ok.copied[0][1]}
    assert by_min[d_dec05 + timedelta(hours=7, minutes=58)] == 1
    assert by_min[d_dec05 + timedelta(hours=7, minutes=59)] == 4
    assert by_min[d_dec05 + timedelta(hours=8, minutes=0)] == 4

    # 3) _recompute_for_proof (--spot-audit / --overlap) reads ONLY funding-rest.json.
    async with ArchiveDownloader(ok_dir, fetcher=_fetcher) as dl_proof:
        recompute = await hist._recompute_for_proof(
            _FakePool(conn_ok), dl_proof, None, {}, work_dir=ok_dir
        )
        r_before = await recompute(
            "BARD-USDT-SWAP", d_dec05 + timedelta(hours=7, minutes=58)
        )
        r_after = await recompute(
            "BARD-USDT-SWAP", d_dec05 + timedelta(hours=7, minutes=59)
        )
    assert r_before is not None and r_before["funding_interval_hours"] == 1
    assert r_after is not None and r_after["funding_interval_hours"] == 4


def test_import_history_modules_with_cryptofeed_blocked():
    """Fresh Python process proves history* + rest import cleanly without cryptofeed."""
    script = """
import sys

class _BlockCryptofeed:
    def find_spec(self, fullname, path, target=None):
        if fullname == "cryptofeed" or fullname.startswith("cryptofeed."):
            raise ModuleNotFoundError("cryptofeed blocked by test")
        return None

sys.meta_path.insert(0, _BlockCryptofeed())
sys.modules["cryptofeed"] = None

import backend.binance.history
import backend.binance.history_sources
import backend.binance.history_proof
import backend.binance.rest

assert sys.modules.get("cryptofeed") is None
assert "backend.binance.ingest" not in sys.modules
assert "backend.binance.refill" not in sys.modules
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}"


async def test_resume_compression_job_retries_three_times_and_logs_error(monkeypatch):
    # 1) Fails twice then succeeds on 3rd attempt.
    class _FlakyConn:
        def __init__(self, fail_times: int) -> None:
            self.fail_times = fail_times
            self.calls = 0

        async def execute(self, sql: str, *args: Any) -> str:
            self.calls += 1
            if self.calls <= self.fail_times:
                raise RuntimeError(f"db blip {self.calls}")
            return "OK"

    conn_ok = _FlakyConn(fail_times=2)
    assert await resume_compression_job(conn_ok, 77, retry_delay=0.0) is True
    assert conn_ok.calls == 3

    # 2) Fails all 3 attempts -> returns False and logs an error with job_id.
    logged_errors: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        hist.log,
        "error",
        lambda event, **kw: logged_errors.append((event, kw)),
    )
    conn_bad = _FlakyConn(fail_times=5)
    assert await resume_compression_job(conn_bad, 88, retry_delay=0.0) is False
    assert conn_bad.calls == 3
    assert len(logged_errors) == 1
    assert logged_errors[0][0] == "bn_history_resume_compression_failed"
    assert logged_errors[0][1]["job_id"] == 88
    assert logged_errors[0][1]["attempts"] == 3


async def test_run_cli_uses_360s_command_timeout_for_minutes_phase(
    monkeypatch, tmp_path
):
    seen_timeouts: list[float | None] = []

    class _DummyPool:
        async def close(self) -> None:
            return None

    async def _fake_make_pool(settings: Any, *, command_timeout: float | None = None):
        seen_timeouts.append(command_timeout)
        return _DummyPool()

    async def _fake_run_history(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {"phase": kwargs["phase"], "errors": 0, "ready": True}

    monkeypatch.setattr(hist, "_make_pool", _fake_make_pool)
    monkeypatch.setattr(hist, "run_history", _fake_run_history)
    monkeypatch.setattr(hist, "configure_logging", lambda *_: None)

    args = hist.build_parser().parse_args(
        ["--phase", "minutes", "--dry-run", "--work-dir", str(tmp_path)]
    )
    rc = await hist._run_cli(args)
    assert rc == 0
    assert seen_timeouts == [360.0]
    assert hist.ARCHIVE_STATEMENT_TIMEOUT_SQL == "SET LOCAL statement_timeout = '30s'"
    assert hist.CHUNK_STATEMENT_TIMEOUT_SQL == "SET LOCAL statement_timeout = '300s'"


async def test_funding_phase_checkpoint_403_stop_resume_and_append(tmp_path):
    from backend.binance.rest import RateLimited

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    ms0 = int(t0.timestamp() * 1000)
    # 50 rows across 25 pages (page_limit=2): BTCUSDT + ETHUSDT every hour.
    all_rows = [
        {
            "symbol": "BTCUSDT" if i % 2 == 0 else "ETHUSDT",
            "fundingTime": ms0 + (i // 2) * 3_600_000,
            "fundingRate": f"0.000{(i % 5) + 1}",
        }
        for i in range(50)
    ]

    class _InterruptibleClient:
        def __init__(self, *, fail_on_call: int | None, status: int = 403) -> None:
            self.fail_on_call = fail_on_call
            self.status = status
            self.calls: list[tuple[int | None, int | None]] = []
            self.failed_calls = 0

        async def funding_rate(self, **kwargs: Any) -> list[dict[str, Any]]:
            st = kwargs.get("start_time") or 0
            et = kwargs.get("end_time")
            lim = kwargs.get("limit") or 1000
            self.calls.append((st, et))
            if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
                self.failed_calls += 1
                raise RateLimited(
                    self.status,
                    "/fapi/v1/fundingRate",
                    retry_after=60.0,
                    until=120.0,
                )
            return [
                r
                for r in all_rows
                if r["fundingTime"] >= st and (et is None or r["fundingTime"] <= et)
            ][:lim]

    sleeps: list[float] = []

    async def _rec_sleep(sec: float) -> None:
        sleeps.append(sec)

    ok_redis = _FakeRedis([], collector_raw=json.dumps({"used_weight_1m": 400}))
    end1 = datetime(2026, 12, 20, 23, 59, tzinfo=timezone.utc)

    # 1) Hit HTTP 403 on call 22 (after 20-page checkpoint) -> stops after
    #    EXACTLY 1 failed request, saves cursor, exit_code == 3, 3s pacing.
    c1 = _InterruptibleClient(fail_on_call=22, status=403)
    with pytest.raises(hist.FundingPhaseStopped) as exc_info:
        await hist.run_funding_phase(
            work_dir=tmp_path,
            redis=ok_redis,
            client=c1,
            start=t0,
            end=end1,
            page_limit=2,
            checkpoint_pages=20,
            sleep=_rec_sleep,
        )
    assert exc_info.value.exit_code == 3
    assert exc_info.value.status == 403
    assert len(c1.calls) == 22
    assert c1.failed_calls == 1
    assert len(sleeps) == 21 and all(s == 3.0 for s in sleeps)

    saved_partial = json.loads(
        (tmp_path / hist.FUNDING_REST_FILENAME).read_text(encoding="utf-8")
    )
    assert saved_partial["complete"] is False
    saved_cursor = saved_partial["cursor_ms"]
    assert saved_cursor > ms0

    # 2) Resume continues from saved cursor without re-fetching earlier pages.
    c2 = _InterruptibleClient(fail_on_call=None)
    res2 = await hist.run_funding_phase(
        work_dir=tmp_path,
        redis=ok_redis,
        client=c2,
        start=t0,
        end=end1,
        page_limit=2,
        checkpoint_pages=20,
        sleep=_rec_sleep,
    )
    assert c2.calls[0][0] == saved_cursor
    assert res2["complete"] is True
    assert res2["coins"] == 2
    assert res2["rows"] == 50
    assert res2["pages"] < 10
    assert res2["seconds"] >= 0.0

    # 3) Later append run (e.g. next day for 12-21) starts from last stored time
    #    and appends new settlements cleanly.
    extra_ms = int(datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc).timestamp() * 1000)
    all_rows.append(
        {"symbol": "BTCUSDT", "fundingTime": extra_ms, "fundingRate": "-0.0005"}
    )
    c3 = _InterruptibleClient(fail_on_call=None)
    end2 = datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc)
    res3 = await hist.run_funding_phase(
        work_dir=tmp_path,
        redis=ok_redis,
        client=c3,
        start=t0,
        end=end2,
        page_limit=2,
        checkpoint_pages=20,
        sleep=_rec_sleep,
    )
    assert c3.calls[0][0] == ms0 + 24 * 3_600_000  # last stored ms before append
    assert res3["complete"] is True
    assert res3["rows"] == 51
    assert res3["fetched_to"] == end2.isoformat()


@pytest.mark.parametrize("status", [403, 418, 429])
async def test_funding_phase_cli_returns_exit_code_3_on_rate_limit(
    monkeypatch, tmp_path, status: int
):
    from backend.binance.rest import RateLimited

    class _DummyRedis:
        def __init__(self, _settings: Any) -> None:
            pass

        async def connect(self) -> None:
            return None

        async def close(self) -> None:
            return None

        def connection(self) -> Any:
            return _FakeRedis(
                [], collector_raw=json.dumps({"used_weight_1m": 100})
            ).connection()

    real_run_funding_phase = hist.run_funding_phase

    async def _fail_funding_phase(*, work_dir: Path, redis: Any) -> dict[str, Any]:
        class _OneShotFail:
            calls = 0

            async def funding_rate(self, **_: Any) -> list[dict[str, Any]]:
                self.calls += 1
                raise RateLimited(
                    status, "/fapi/v1/fundingRate", retry_after=60.0, until=120.0
                )

        c = _OneShotFail()
        try:
            return await real_run_funding_phase(
                work_dir=work_dir, redis=redis, client=c
            )
        finally:
            assert c.calls == 1

    monkeypatch.setattr(hist, "RedisClient", _DummyRedis)
    monkeypatch.setattr(hist, "run_funding_phase", _fail_funding_phase)
    monkeypatch.setattr(hist, "configure_logging", lambda *_: None)

    args = hist.build_parser().parse_args(
        ["--phase", "funding", "--work-dir", str(tmp_path)]
    )
    assert await hist._run_cli(args) == 3


async def test_funding_phase_stops_on_high_redis_weight_or_missing_status(tmp_path):
    class _NeverCallClient:
        def __init__(self) -> None:
            self.calls = 0

        async def funding_rate(self, **_: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return []

    # 1) used_weight_1m > 2000 stops BEFORE making any REST request (1600 is allowed).
    c_mid = _NeverCallClient()
    mid_redis = _FakeRedis([], collector_raw=json.dumps({"used_weight_1m": 1600}))
    mid_res = await hist.run_funding_phase(
        work_dir=tmp_path / "mid", redis=mid_redis, client=c_mid
    )
    assert mid_res["complete"] is True
    assert c_mid.calls == 1

    c_heavy = _NeverCallClient()
    heavy_redis = _FakeRedis([], collector_raw=json.dumps({"used_weight_1m": 2001}))
    with pytest.raises(hist.FundingPhaseStopped) as exc_heavy:
        await hist.run_funding_phase(
            work_dir=tmp_path / "heavy", redis=heavy_redis, client=c_heavy
        )
    assert exc_heavy.value.exit_code == 3
    assert "2001" in exc_heavy.value.reason
    assert c_heavy.calls == 0

    # 2) Missing collector:binance:status stops BEFORE making any REST request.
    c_miss = _NeverCallClient()
    miss_redis = _FakeRedis([], collector_pttl=-2, collector_raw=None)
    with pytest.raises(hist.FundingPhaseStopped) as exc_miss:
        await hist.run_funding_phase(
            work_dir=tmp_path / "miss", redis=miss_redis, client=c_miss
        )
    assert exc_miss.value.exit_code == 3
    assert "missing" in exc_miss.value.reason
    assert c_miss.calls == 0


def test_load_funding_rest_file_refusal_cases_and_live_cap(tmp_path):
    req_dec20 = datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)
    req_dec21 = LIVE_MINUTE_START  # 2026-12-21 08:42 UTC cap

    # 1) Missing file -> refuses with --phase funding hint
    with pytest.raises(RuntimeError, match="--phase funding"):
        hist.load_funding_rest_file(tmp_path / "none", required_until=req_dec20)

    # 2) complete != True -> refuses with --phase funding hint
    d_inc = tmp_path / "incomplete"
    hist._write_json_atomic(
        d_inc / hist.FUNDING_REST_FILENAME,
        {
            "fetched_from": "2026-12-01T00:00:00+00:00",
            "fetched_to": "2026-12-21T12:00:00+00:00",
            "complete": False,
            "rows": {},
        },
    )
    with pytest.raises(RuntimeError, match="Incomplete funding cache.*--phase funding"):
        hist.load_funding_rest_file(d_inc, required_until=req_dec20)

    # 3) fetched_to earlier than end of requested day -> refuses
    d_early = tmp_path / "early"
    hist._write_json_atomic(
        d_early / hist.FUNDING_REST_FILENAME,
        {
            "fetched_from": "2026-12-01T00:00:00+00:00",
            "fetched_to": "2026-12-20T12:00:00+00:00",
            "complete": True,
            "rows": {},
        },
    )
    with pytest.raises(RuntimeError, match="earlier than required.*--phase funding"):
        hist.load_funding_rest_file(d_early, required_until=req_dec20)

    # 4) fetched_to == LIVE_MINUTE_START (08:42) satisfies 2026-12-21 (capped)
    d_cap = tmp_path / "cap"
    hist._write_json_atomic(
        d_cap / hist.FUNDING_REST_FILENAME,
        {
            "fetched_from": "2026-12-01T00:00:00+00:00",
            "fetched_to": LIVE_MINUTE_START.isoformat(),
            "complete": True,
            "rows": {
                "BTCUSDT": [
                    [
                        int(
                            datetime(
                                2026, 12, 21, 8, 0, tzinfo=timezone.utc
                            ).timestamp()
                            * 1000
                        ),
                        "0.0001",
                    ]
                ]
            },
        },
    )
    loaded = hist.load_funding_rest_file(d_cap, required_until=req_dec21)
    assert loaded["BTCUSDT"] == [
        (datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc), None, Decimal("0.0001"))
    ]


async def test_pool_creation_failure_still_resumes_compression_job(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )

    def _boom_pool(*args: Any, **kwargs: Any) -> Any:
        raise OSError("cannot spawn worker processes")

    monkeypatch.setattr(hist, "ProcessPoolExecutor", _boom_pool)
    conn = _FakeConn(comp_job={"job_id": 61, "scheduled": True})

    with pytest.raises(OSError, match="cannot spawn worker processes"):
        await run_history(
            _FakePool(conn),
            since=date(2026, 11, 10),
            until=date(2026, 11, 10),
            work_dir=tmp_path,
            workers=2,
        )

    alter_calls = [(s, a) for s, a in conn.executed if "public.alter_job(" in s]
    assert alter_calls == [
        ("SELECT public.alter_job($1, scheduled => false)", (61,)),
        ("SELECT public.alter_job($1, scheduled => true)", (61,)),
    ]
    assert conn.comp_job["scheduled"] is True


async def test_cleanup_step_failures_isolated_and_resume_runs_first(
    monkeypatch, tmp_path
):
    from concurrent.futures import Future

    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    events: list[str] = []
    created_pool_kwargs: list[dict[str, Any]] = []

    class _BoomPoolExec:
        def __init__(self, **kwargs: Any) -> None:
            created_pool_kwargs.append(kwargs)

        def submit(self, fn: Any, *args: Any, **kwargs: Any) -> Future[Any]:
            fut: Future[Any] = Future()
            fut.set_result([])
            return fut

        def shutdown(self, *, wait: bool = True, cancel_futures: bool = False) -> None:
            assert wait is True
            assert cancel_futures is True
            events.append("shutdown")
            raise RuntimeError("pool shutdown failed")

    class _BoomDownloader:
        def __init__(self, work_dir: Path) -> None:
            self.work_dir = work_dir

        async def download(
            self, url: str, *, verify_checksum: bool = True
        ) -> Path | None:
            if "metrics" in url:
                return None
            p = self.work_dir / f"{hashlib.md5(url.encode()).hexdigest()}.zip"
            p.write_bytes(b"")
            return p

        def cleanup(self, path: Path | None) -> None:
            if path is None:
                return
            events.append("cleanup")
            raise RuntimeError("cleanup boom")

        async def aclose(self) -> None:
            events.append("aclose")
            raise RuntimeError("aclose boom")

    real_resume = hist.resume_compression_job

    async def _tracked_resume(pool: Any, job_id: int | None, **kwargs: Any) -> bool:
        events.append("resume")
        return await real_resume(pool, job_id, **kwargs)

    monkeypatch.setattr(hist, "ProcessPoolExecutor", _BoomPoolExec)
    monkeypatch.setattr(hist.src, "ArchiveDownloader", _BoomDownloader)
    monkeypatch.setattr(hist, "resume_compression_job", _tracked_resume)

    conn = _FakeConn(comp_job={"job_id": 62, "scheduled": True})
    res = await run_history(
        _FakePool(conn),
        since=date(2026, 11, 10),
        until=date(2026, 11, 10),
        work_dir=tmp_path,
        workers=2,
    )
    assert res["errors"] == 0
    assert conn.comp_job["scheduled"] is True
    assert created_pool_kwargs[0]["mp_context"].get_start_method() == "spawn"
    assert created_pool_kwargs[0]["initializer"] is hist._init_worker
    assert events[0] == "shutdown"
    assert events[1] == "resume"
    assert "cleanup" in events[2:]
    assert events[-1] == "aclose"


async def test_cancel_during_run_resumes_job_cancels_queued_and_leaves_resumable(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: _DiskUsage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    symbols = [
        {
            "symbol": f"COIN{i}-USDT-SWAP",
            "binance_symbol": f"COIN{i}USDT",
            "onboard_at": None,
        }
        for i in range(6)
    ]
    conn = _FakeConn(
        comp_job={"job_id": 63, "scheduled": True},
        active_symbols=symbols,
    )
    started: list[str] = []
    two_in_flight = asyncio.Event()

    async def _slow_coin(meta: dict[str, Any], day: date) -> tuple[int, dict[str, Any]]:
        started.append(meta["symbol"])
        if len(started) >= 2:
            two_in_flight.set()
        await asyncio.Event().wait()
        return 10, {"klines": "x.zip"}

    # Also verify asyncio.shield keeps resume_compression_job alive even if
    # the outer task is cancelled a second time while resuming!
    real_resume = hist.resume_compression_job
    resume_entered = asyncio.Event()
    resume_release = asyncio.Event()

    async def _shielded_resume(pool: Any, job_id: int | None, **kwargs: Any) -> bool:
        resume_entered.set()
        await resume_release.wait()
        return await real_resume(pool, job_id, **kwargs)

    monkeypatch.setattr(hist, "resume_compression_job", _shielded_resume)

    task = asyncio.create_task(
        run_history(
            _FakePool(conn),
            since=date(2026, 12, 20),
            until=date(2026, 12, 20),
            work_dir=tmp_path,
            workers=2,
            process_coin_day=_slow_coin,
        )
    )
    await asyncio.wait_for(two_in_flight.wait(), timeout=5.0)
    task.cancel()
    await asyncio.wait_for(resume_entered.wait(), timeout=5.0)
    # Second cancel during resume must NOT abort resume_compression_job.
    task.cancel()
    await asyncio.sleep(0)
    resume_release.set()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.comp_job["scheduled"] is True
    assert len(started) == 2  # queued coins C2..C5 never started
    states = {row[0]: row[2] for row in conn.progress}
    assert set(states) == set(started)
    assert all(st == "pending" for st in states.values())
    assert not any(row[2] == "done" for row in conn.progress)


def test_sigterm_subprocess_exits_143_and_resumes_compression(tmp_path):
    marker = tmp_path / "sigterm_state.json"
    work_dir = tmp_path / "work"
    script = f"""
import asyncio, json, sys
from contextlib import asynccontextmanager
from pathlib import Path
from collections import namedtuple
from backend.binance import history as hist

_Disk = namedtuple("_Disk", ["total", "used", "free"])
hist.shutil.disk_usage = lambda _: _Disk(200 * 1024**3, 100 * 1024**3, 100 * 1024**3)
hist.configure_logging = lambda *_: None

class _Conn:
    def __init__(self):
        self.comp_job = {{"job_id": 91, "scheduled": True}}
        self.progress = []
        self._in_txn = False
    def is_in_transaction(self):
        return self._in_txn
    @asynccontextmanager
    async def transaction(self, readonly=False):
        self._in_txn = True
        try:
            yield self
        finally:
            self._in_txn = False
    async def execute(self, sql, *args):
        if "alter_job($1, scheduled => false)" in sql:
            self.comp_job["scheduled"] = False
        elif "alter_job($1, scheduled => true)" in sql:
            self.comp_job["scheduled"] = True
        elif "INSERT INTO bn.history_progress" in sql:
            self.progress.append(args)
        return "OK"
    async def fetchval(self, sql, *args):
        return "bn.ok" if "to_regclass(" in sql else None
    async def fetchrow(self, sql, *args):
        return dict(self.comp_job) if "timescaledb_information.jobs" in sql else None
    async def fetch(self, sql, *args):
        if "FROM public.bn_symbols" in sql:
            return [
                {{
                    "symbol": f"S{{i}}-USDT-SWAP",
                    "binance_symbol": f"S{{i}}USDT",
                    "onboard_at": None,
                }}
                for i in range(10)
            ]
        return []

class _Pool:
    def __init__(self, conn):
        self.conn = conn
        self.closed = False
    @asynccontextmanager
    async def acquire(self):
        yield self.conn
    async def close(self):
        self.closed = True

class _Redis:
    def __init__(self, _settings):
        pass
    async def connect(self):
        return None
    async def close(self):
        return None
    def connection(self):
        class _C:
            async def get(self, key):
                return '{{"owner": true}}' if key == hist.COLLECTOR_STATUS_KEY else None
            async def pttl(self, key):
                return 55000
        return _C()

conn = _Conn()
pool = _Pool(conn)
started = []

async def _make_pool(*a, **kw):
    return pool

orig_run_history = hist.run_history

async def _wrapped_run_history(*a, **kw):
    async def _slow_coin(meta, day):
        started.append(meta["symbol"])
        if len(started) == 2:
            print("READY", flush=True)
        await asyncio.sleep(60)
        return 1, {{}}
    kw["process_coin_day"] = _slow_coin
    return await orig_run_history(*a, **kw)

hist._make_pool = _make_pool
hist.RedisClient = _Redis
hist.run_history = _wrapped_run_history

rc = asyncio.run(
    hist._run_cli(
        hist.build_parser().parse_args(
            [
                "--phase", "minutes",
                "--since", "2026-12-20",
                "--until", "2026-12-20",
                "--workers", "2",
                "--work-dir", {str(work_dir)!r},
            ]
        )
    )
)
Path({str(marker)!r}).write_text(
    json.dumps(
        {{
            "rc": rc,
            "comp_scheduled": conn.comp_job["scheduled"],
            "pool_closed": pool.closed,
            "started": len(started),
            "done": sum(1 for r in conn.progress if r[2] == "done"),
        }}
    ),
    encoding="utf-8",
)
sys.exit(rc)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        ready_line = proc.stdout.readline().strip()
        if ready_line != "READY":
            err_txt = proc.stderr.read() if proc.stderr else ""
            pytest.fail(
                f"child failed to reach READY ({ready_line!r}); stderr={err_txt}"
            )
        proc.send_signal(signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=15)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    assert proc.returncode == 143, f"stdout={stdout}\nstderr={stderr}"
    state = json.loads(marker.read_text(encoding="utf-8"))
    assert state == {
        "rc": 143,
        "comp_scheduled": True,
        "pool_closed": True,
        "started": 2,
        "done": 0,
    }


async def test_run_cli_sigint_exits_130_and_cancels_once(monkeypatch, tmp_path):
    entered = asyncio.Event()
    cleanup_started = asyncio.Event()
    cleanup_finished = False
    second_sig_sent = False

    class _DummyPool:
        async def close(self) -> None:
            return None

    class _DummyRedis:
        def __init__(self, _settings: Any) -> None:
            pass

        async def connect(self) -> None:
            return None

        async def close(self) -> None:
            return None

    async def _fake_make_pool(*args: Any, **kwargs: Any) -> _DummyPool:
        return _DummyPool()

    async def _fake_run_history(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal cleanup_finished
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleanup_started.set()
            await asyncio.sleep(0.05)
            cleanup_finished = True
        return {"errors": 0}

    monkeypatch.setattr(hist, "_make_pool", _fake_make_pool)
    monkeypatch.setattr(hist, "RedisClient", _DummyRedis)
    monkeypatch.setattr(hist, "run_history", _fake_run_history)
    monkeypatch.setattr(hist, "configure_logging", lambda *_: None)

    args = hist.build_parser().parse_args(
        ["--phase", "minutes", "--work-dir", str(tmp_path)]
    )
    cli_coro = asyncio.create_task(hist._run_cli(args))
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    os.kill(os.getpid(), signal.SIGINT)
    await asyncio.wait_for(cleanup_started.wait(), timeout=5.0)
    # A second SIGINT during finally cleanup must be ignored (cancel ONCE).
    os.kill(os.getpid(), signal.SIGINT)
    second_sig_sent = True

    rc = await asyncio.wait_for(cli_coro, timeout=5.0)
    assert second_sig_sent is True
    assert cleanup_finished is True
    assert rc == 130


def test_spawn_worker_matches_in_process_and_sets_blas_and_nice(tmp_path):
    day = date(2026, 11, 10)
    t0 = datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc)
    ms0 = int(t0.timestamp() * 1000)
    kline_path = tmp_path / "BTCUSDT-1m-2026-11.zip"
    mark_path = tmp_path / "BTCUSDT-mark-2026-11.zip"
    idx_path = tmp_path / "BTCUSDT-index-2026-11.zip"
    prem_path = tmp_path / "BTCUSDT-prem-2026-11.zip"
    fr_path = tmp_path / "BTCUSDT-fr-2026-11.zip"
    kline_path.write_bytes(
        _zip_csv(
            "BTCUSDT-1m-2026-11.csv",
            f"{ms0},100,101,99,100.5,10,{ms0 + 59999},1005,25,6,603,0\n",
        )
    )
    price_bytes = _zip_csv(
        "BTCUSDT-1m-2026-11.csv",
        f"{ms0},100.1,100.2,100.0,100.15,{ms0 + 59999},0,0,0,0,0,0\n",
    )
    mark_path.write_bytes(price_bytes)
    idx_path.write_bytes(price_bytes)
    prem_path.write_bytes(
        _zip_csv(
            "BTCUSDT-1m-2026-11.csv",
            f"{ms0},0.0001,0.0002,0.0001,0.00015,{ms0 + 59999},0,0,0,0,0,0\n",
        )
    )
    fr_path.write_bytes(
        _zip_csv(
            "BTCUSDT-fundingRate-2026-11.csv",
            f"calc_time,funding_interval_hours,last_funding_rate\n{ms0},8,0.0001\n",
        )
    )

    paths = {
        "klines": [kline_path],
        "markPriceKlines": [mark_path],
        "indexPriceKlines": [idx_path],
        "premiumIndexKlines": [prem_path],
        "fundingRate": [fr_path],
        "metrics": [],
    }
    end_excl = datetime(2026, 11, 11, 0, 0, tzinfo=timezone.utc)
    rest_settlements = [(t0, None, Decimal("0.0001"))]

    in_proc = hist._parse_and_build_day(
        "BTC-USDT-SWAP",
        day,
        None,
        paths,
        end_excl,
        [],
        rest_settlements,
    )
    assert len(in_proc) == 1

    with hist.ProcessPoolExecutor(
        max_workers=1,
        mp_context=multiprocessing.get_context("spawn"),
        initializer=hist._init_worker,
    ) as pool_exec:
        spawn_rows = pool_exec.submit(
            hist._parse_and_build_day,
            "BTC-USDT-SWAP",
            day,
            None,
            paths,
            end_excl,
            [],
            rest_settlements,
        ).result(timeout=30)
        openblas = pool_exec.submit(os.getenv, "OPENBLAS_NUM_THREADS").result(
            timeout=15
        )
        omp = pool_exec.submit(os.getenv, "OMP_NUM_THREADS").result(timeout=15)
        mkl = pool_exec.submit(os.getenv, "MKL_NUM_THREADS").result(timeout=15)
        worker_nice = pool_exec.submit(os.nice, 0).result(timeout=15)

    assert spawn_rows == in_proc
    assert openblas == "1"
    assert omp == "1"
    assert mkl == "1"
    assert worker_nice >= 10


async def test_incremental_funding_early_stop_preserves_complete_cache_and_resumes(
    tmp_path,
):
    from backend.binance.rest import RateLimited

    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    ms0 = int(t0.timestamp() * 1000)
    end1 = datetime(2026, 12, 20, 23, 59, tzinfo=timezone.utc)
    end2 = datetime(2026, 12, 21, 20, 0, tzinfo=timezone.utc)

    rows_data = [
        {
            "symbol": "BTCUSDT" if i % 2 == 0 else "ETHUSDT",
            "fundingTime": ms0 + (i // 2) * 3_600_000,
            "fundingRate": "0.0001",
        }
        for i in range(6)
    ]

    class _Client:
        def __init__(self, *, fail_on_call: int | None = None) -> None:
            self.fail_on_call = fail_on_call
            self.calls: list[int | None] = []

        async def funding_rate(self, **kwargs: Any) -> list[dict[str, Any]]:
            st = kwargs.get("start_time") or 0
            et = kwargs.get("end_time")
            lim = kwargs.get("limit") or 1000
            self.calls.append(st)
            if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
                raise RateLimited(
                    403, "/fapi/v1/fundingRate", retry_after=60.0, until=120.0
                )
            return [
                r
                for r in rows_data
                if r["fundingTime"] >= st and (et is None or r["fundingTime"] <= et)
            ][:lim]

    async def _no_sleep(_sec: float) -> None:
        return None

    ok_redis = _FakeRedis([], collector_raw=json.dumps({"used_weight_1m": 200}))

    # 1) Initial complete fetch through end1.
    res1 = await hist.run_funding_phase(
        work_dir=tmp_path,
        redis=ok_redis,
        client=_Client(),
        start=t0,
        end=end1,
        page_limit=2,
        checkpoint_pages=2,
        sleep=_no_sleep,
    )
    assert res1["complete"] is True
    assert res1["fetched_to"] == end1.isoformat()
    initial_data = json.loads(
        (tmp_path / hist.FUNDING_REST_FILENAME).read_text(encoding="utf-8")
    )
    initial_cursor = initial_data["cursor_ms"]

    # 2) Append 12 new rows on Dec 21; incremental run hits 403 on call 4
    #    (after checkpoint at page 2 and fetching 3 pages).
    dec21_ms = int(datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    for j in range(12):
        rows_data.append(
            {
                "symbol": "BTCUSDT" if j % 2 == 0 else "ETHUSDT",
                "fundingTime": dec21_ms + (j // 2) * 3_600_000,
                "fundingRate": "0.0002",
            }
        )

    c_inc_403 = _Client(fail_on_call=4)
    with pytest.raises(hist.FundingPhaseStopped) as exc403:
        await hist.run_funding_phase(
            work_dir=tmp_path,
            redis=ok_redis,
            client=c_inc_403,
            start=t0,
            end=end2,
            page_limit=2,
            checkpoint_pages=2,
            sleep=_no_sleep,
        )
    assert exc403.value.exit_code == 3
    assert exc403.value.summary["complete"] is True
    assert exc403.value.summary["fetched_to"] == end1.isoformat()

    after_403 = json.loads(
        (tmp_path / hist.FUNDING_REST_FILENAME).read_text(encoding="utf-8")
    )
    assert after_403["complete"] is True
    assert after_403["fetched_to"] == end1.isoformat()  # old truthful fetched_to!
    saved_cursor = after_403["cursor_ms"]
    assert saved_cursor > initial_cursor
    # Valid for <= end1, refuses > end1 because fetched_to tells the truth!
    assert hist.load_funding_rest_file(tmp_path, required_until=end1)
    with pytest.raises(RuntimeError, match="earlier than required"):
        hist.load_funding_rest_file(tmp_path, required_until=end1 + timedelta(hours=1))

    # 3) High Redis weight (> 2000) also keeps complete=True, old fetched_to, cursor.
    heavy_redis = _FakeRedis([], collector_raw=json.dumps({"used_weight_1m": 2500}))
    c_heavy = _Client()
    with pytest.raises(hist.FundingPhaseStopped) as exc_heavy:
        await hist.run_funding_phase(
            work_dir=tmp_path,
            redis=heavy_redis,
            client=c_heavy,
            start=t0,
            end=end2,
            page_limit=2,
            checkpoint_pages=2,
            sleep=_no_sleep,
        )
    assert exc_heavy.value.exit_code == 3
    assert c_heavy.calls == []
    after_heavy = json.loads(
        (tmp_path / hist.FUNDING_REST_FILENAME).read_text(encoding="utf-8")
    )
    assert after_heavy["complete"] is True
    assert after_heavy["fetched_to"] == end1.isoformat()
    assert after_heavy["cursor_ms"] == saved_cursor

    # 4) Next run resumes directly from saved_cursor and finishes cleanly to end2!
    c_resume = _Client()
    res_final = await hist.run_funding_phase(
        work_dir=tmp_path,
        redis=ok_redis,
        client=c_resume,
        start=t0,
        end=end2,
        page_limit=2,
        checkpoint_pages=2,
        sleep=_no_sleep,
    )
    assert c_resume.calls[0] == saved_cursor
    assert res_final["complete"] is True
    assert res_final["fetched_to"] == end2.isoformat()
    assert res_final["rows"] == len(rows_data)
    assert hist.load_funding_rest_file(tmp_path, required_until=end2)


# ---------------------------------------------------------------------------
# S6 fix9: chunk-lock retries, graceful skip, cancel-responsive pause, leftover sweep
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "exc_cls",
    [
        pytest.importorskip("asyncpg").exceptions.LockNotAvailableError,
        pytest.importorskip("asyncpg").exceptions.QueryCanceledError,
        pytest.importorskip("asyncpg").exceptions.DeadlockDetectedError,
    ],
)
@pytest.mark.parametrize("op", ["compress", "decompress"])
async def test_chunk_lock_retry_once_and_exhausted_delays(
    monkeypatch: pytest.MonkeyPatch,
    exc_cls: type[Exception],
    op: str,
) -> None:
    assert hist.CHUNK_LOCK_RETRY_DELAYS_SECONDS == (5.0, 10.0, 20.0, 30.0)
    fn = compress_day_chunks if op == "compress" else decompress_day_chunks
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(hist.asyncio, "sleep", fake_sleep)

    # 1) Fails once -> retries after 5.0 s -> succeeds; lock_timeout set each attempt
    class _RetryOnceConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__()
            self.attempts = 0

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "show_chunks(" in sql:
                self.attempts += 1
                if self.attempts == 1:
                    raise exc_cls("chunk locked")
            return await super().fetch(sql, *args)

    conn_once = _RetryOnceConn()
    assert await fn(_FakePool(conn_once), date(2026, 12, 10)) == 1
    assert conn_once.attempts == 2
    assert sleeps == [5.0]
    lock_sets = [s for s, _ in conn_once.executed if "lock_timeout" in s]
    assert len(lock_sets) == 2

    # 2) Fails all 5 attempts -> exact 5/10/20/30 s pauses -> raises after 5th attempt
    sleeps.clear()

    class _AlwaysFailConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__()
            self.attempts = 0

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "show_chunks(" in sql:
                self.attempts += 1
                raise exc_cls("chunk still locked")
            return await super().fetch(sql, *args)

    conn_fail = _AlwaysFailConn()
    with pytest.raises(exc_cls):
        await fn(_FakePool(conn_fail), date(2026, 12, 10))
    assert conn_fail.attempts == 5
    assert sleeps == [5.0, 10.0, 20.0, 30.0]


async def test_run_history_compress_always_locked_logs_continues_and_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    monkeypatch.setattr(hist, "CHUNK_LOCK_RETRY_DELAYS_SECONDS", (0.0, 0.0, 0.0, 0.0))
    warnings: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        hist.log,
        "warning",
        lambda event, **kw: warnings.append((event, kw)),
    )

    day_locked = date(2026, 12, 10)
    day_ok = date(2026, 12, 9)

    class _LockCompressConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__(
                active_symbols=[
                    {
                        "symbol": "BTC-USDT-SWAP",
                        "binance_symbol": "BTCUSDT",
                        "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                    }
                ]
            )
            self.compress_calls: list[date] = []

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "compress_chunk(" in sql and "decompress_chunk(" not in sql:
                # args[1] is start - 1us, so (args[1] + 1us).date() is the day
                target_day = (args[1] + timedelta(microseconds=1)).date()
                self.compress_calls.append(target_day)
                if target_day == day_locked:
                    raise asyncpg.exceptions.LockNotAvailableError("busy reader")
            return await super().fetch(sql, *args)

    conn = _LockCompressConn()
    processed: list[date] = []

    async def fake_process(meta: dict[str, Any], day: date):
        processed.append(day)
        return 1440, {"day": day.isoformat()}

    res = await run_history(
        _FakePool(conn),
        phase="minutes",
        since=day_ok,
        until=day_locked,
        work_dir=tmp_path,
        workers=1,
        redis=_FakeRedis([{"last_tick_seconds": 1.0}]),
        process_coin_day=fake_process,
    )
    assert processed == [day_locked, day_ok]
    assert res["days_processed"] == ["2026-12-10", "2026-12-09"]
    assert res["rows_written"] == 2880
    assert res["uncompressed_days"] == ["2026-12-10"]
    assert res["skipped_days"] == []
    assert conn.comp_job is not None and conn.comp_job["scheduled"] is True
    assert any(
        ev == "bn_history_chunk_compress_skipped" and kw.get("day") == "2026-12-10"
        for ev, kw in warnings
    )


async def test_run_history_decompress_locked_skips_day_keeps_pending_and_continues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    monkeypatch.setattr(hist, "CHUNK_LOCK_RETRY_DELAYS_SECONDS", (0.0, 0.0, 0.0, 0.0))
    warnings: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        hist.log,
        "warning",
        lambda event, **kw: warnings.append((event, kw)),
    )

    day_locked = date(2026, 12, 10)
    day_ok = date(2026, 12, 9)

    class _LockDecompressConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__(
                active_symbols=[
                    {
                        "symbol": "BTC-USDT-SWAP",
                        "binance_symbol": "BTCUSDT",
                        "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                    }
                ]
            )

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "decompress_chunk(" in sql:
                target_day = (args[1] + timedelta(microseconds=1)).date()
                if target_day == day_locked:
                    raise asyncpg.exceptions.LockNotAvailableError("busy reader")
            return await super().fetch(sql, *args)

    conn = _LockDecompressConn()
    processed: list[date] = []

    async def fake_process(meta: dict[str, Any], day: date):
        processed.append(day)
        return 1440, {"day": day.isoformat()}

    res = await run_history(
        _FakePool(conn),
        phase="minutes",
        since=day_ok,
        until=day_locked,
        work_dir=tmp_path,
        workers=1,
        redis=_FakeRedis([{"last_tick_seconds": 1.0}]),
        process_coin_day=fake_process,
    )
    assert processed == [day_ok]
    assert res["days_processed"] == ["2026-12-09"]
    assert res["skipped_days"] == ["2026-12-10"]
    assert res["uncompressed_days"] == []
    # Locked day was never marked done in bn.history_progress (stays pending)
    recorded_days = {row[1] for row in conn.progress}
    assert day_ok in recorded_days
    assert day_locked not in recorded_days
    assert any(
        ev == "bn_history_chunk_decompress_skipped" and kw.get("day") == "2026-12-10"
        for ev, kw in warnings
    )


async def test_chunk_retry_pause_reacts_to_cancel_and_resumes_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    # Long retry pause so cancelling must interrupt immediately instead of sleeping 60s.
    monkeypatch.setattr(hist, "CHUNK_LOCK_RETRY_DELAYS_SECONDS", (60.0, 60.0))
    entered_sleep = asyncio.Event()
    real_sleep = asyncio.sleep

    async def tracked_sleep(delay: float) -> None:
        if delay >= 60.0:
            entered_sleep.set()
        await real_sleep(delay)

    monkeypatch.setattr(hist.asyncio, "sleep", tracked_sleep)

    class _LockOnceConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__(
                active_symbols=[
                    {
                        "symbol": "BTC-USDT-SWAP",
                        "binance_symbol": "BTCUSDT",
                        "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                    }
                ]
            )

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "compress_chunk(" in sql and "decompress_chunk(" not in sql:
                raise asyncpg.exceptions.LockNotAvailableError("busy")
            return await super().fetch(sql, *args)

    conn = _LockOnceConn()

    async def fake_process(meta: dict[str, Any], day: date):
        return 1440, {"day": day.isoformat()}

    task = asyncio.create_task(
        run_history(
            _FakePool(conn),
            phase="minutes",
            since=date(2026, 12, 10),
            until=date(2026, 12, 10),
            work_dir=tmp_path,
            workers=1,
            redis=_FakeRedis([{"last_tick_seconds": 1.0}]),
            process_coin_day=fake_process,
        )
    )
    await asyncio.wait_for(entered_sleep.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2.0)
    assert conn.comp_job is not None and conn.comp_job["scheduled"] is True


async def test_leftover_uncompressed_days_compressed_at_end_and_next_run_never_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    monkeypatch.setattr(hist, "CHUNK_LOCK_RETRY_DELAYS_SECONDS", (0.0, 0.0, 0.0, 0.0))
    live_day = hist.LIVE_MINUTE_START.date()
    day_prev = live_day - timedelta(days=1)
    day_older = live_day - timedelta(days=2)

    class _ChunkTrackingConn(_FakeConn):
        def __init__(
            self,
            *,
            done_pairs: list[dict[str, Any]],
            uncompressed: set[date],
            fail_compress_first_n: dict[date, int] | None = None,
        ) -> None:
            super().__init__(
                active_symbols=[
                    {
                        "symbol": "BTC-USDT-SWAP",
                        "binance_symbol": "BTCUSDT",
                        "onboard_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
                    }
                ],
                done_pairs=done_pairs,
            )
            self.uncompressed = set(uncompressed)
            self.fail_left = dict(fail_compress_first_n or {})
            self.compressed_days: list[date] = []

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "timescaledb_information.chunks" in sql:
                start_ts, end_ts = args[0], args[1]
                return [
                    {"day": d}
                    for d in sorted(self.uncompressed, reverse=True)
                    if start_ts <= hist._day_utc(d)
                    and hist._day_utc(d + timedelta(days=1)) <= end_ts
                ]
            if "compress_chunk(" in sql and "decompress_chunk(" not in sql:
                target_day = (args[1] + timedelta(microseconds=1)).date()
                if self.fail_left.get(target_day, 0) > 0:
                    self.fail_left[target_day] -= 1
                    raise asyncpg.exceptions.LockNotAvailableError("temp lock")
                self.compressed_days.append(target_day)
                self.uncompressed.discard(target_day)
                return [{"chunk": "_hyper_1_0"}]
            return await super().fetch(sql, *args)

    # 1) End-of-run sweep: day_prev fails 5 tries in loop, day_older runs next,
    #    then end-of-run sweep compresses day_prev (never live_day!).
    conn1 = _ChunkTrackingConn(
        done_pairs=[],
        uncompressed={live_day, day_prev, day_older},
        fail_compress_first_n={day_prev: 5},
    )

    async def fake_process(meta: dict[str, Any], day: date):
        return 1440, {"day": day.isoformat()}

    res1 = await run_history(
        _FakePool(conn1),
        phase="minutes",
        since=day_older,
        until=live_day,
        work_dir=tmp_path,
        workers=1,
        redis=_FakeRedis([{"last_tick_seconds": 1.0}]),
        process_coin_day=fake_process,
    )
    assert day_prev in conn1.compressed_days
    assert day_older in conn1.compressed_days
    assert live_day not in conn1.compressed_days
    assert res1["uncompressed_days"] == []
    assert conn1.uncompressed == {live_day}

    # 2) Start-of-next-run sweep: day_prev was already finished in a prior run with a
    #    leftover uncompressed chunk; day_older is still pending; live_day is live.
    #    Start sweep compresses day_prev before day_older and never touches live_day.
    conn2 = _ChunkTrackingConn(
        done_pairs=[{"symbol": "BTC-USDT-SWAP", "day": day_prev}],
        uncompressed={live_day, day_prev, day_older},
    )
    processed2: list[date] = []

    async def fake_process2(meta: dict[str, Any], day: date):
        # By the time day_older starts, day_prev's leftover chunk is already compressed!
        assert day_prev in conn2.compressed_days
        assert day_older not in conn2.compressed_days
        processed2.append(day)
        return 1440, {"day": day.isoformat()}

    res2 = await run_history(
        _FakePool(conn2),
        phase="minutes",
        since=day_older,
        until=live_day,
        work_dir=tmp_path,
        workers=1,
        redis=_FakeRedis([{"last_tick_seconds": 1.0}]),
        process_coin_day=fake_process2,
    )
    assert processed2 == [live_day, day_older]
    assert conn2.compressed_days == [day_prev, day_older]
    assert live_day not in conn2.compressed_days
    assert res2["uncompressed_days"] == []
    assert conn2.uncompressed == {live_day}

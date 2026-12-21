"""Unit and DB integration tests for Binance periodic integrity checks."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import pytest

from backend.api.schemas import IntegrityRun
from backend.binance import integrity as bn_integrity
from backend.binance.features import (
    EXTRA_COLUMNS,
    LIVE_MINUTE_START,
    compute_and_store_minute,
)
from backend.binance.integrity import (
    BINANCE_INTEGRITY_CHECKS,
    INTEGRITY_MAX_RUNS,
    INTEGRITY_REDIS_KEY,
    INTEGRITY_SCHEDULE_MINUTES,
    INTEGRITY_TOTAL_TIMEOUT_SECONDS,
    LS_STATUS_COLUMNS,
    MAX_MINUTES,
    MAX_SYMBOLS,
    NEW_ACTIVE_GRACE,
    TIER_CHANGE_TOLERANCE,
    _build_scope,
    _check_missing_book,
    _check_missing_candles,
    _check_missing_oi,
    _check_missing_ratio,
    _check_recompute,
    _failure_from_row,
    _format_failure,
    run_and_record_binance_integrity,
    run_binance_integrity,
)
from backend.config.settings import venue_cache_key
from backend.features.models import MarketFeature1Min

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
MIGRATIONS = (
    "migrate_bn_symbols.sql",
    "migrate_bn_streams.sql",
    "migrate_bn_oi_ratios.sql",
    "migrate_bn_book.sql",
    "migrate_bn_features.sql",
)

NOW = datetime(2026, 12, 22, 12, 2, 15, tzinfo=timezone.utc)
NOW_MIN = datetime(2026, 12, 22, 12, 2, tzinfo=timezone.utc)
WINDOW_END = datetime(2026, 12, 22, 11, 54, tzinfo=timezone.utc)
WINDOW_START = datetime(2026, 12, 22, 9, 54, tzinfo=timezone.utc)


def _sample_feature_row(
    symbol: str = "BTC-USDT-SWAP",
    minute: datetime = datetime(2026, 12, 22, 11, 30, tzinfo=timezone.utc),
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
        account_ls_status="VALID",
        top_position_ls_status="VALID",
        top_account_ls_status="NOT_COLLECTED",
        coverage=1.0,
        quality=1.0,
        source_flags=31,
        age_seconds=0,
        is_final=True,
        revision_count=1,
    ).model_dump()
    for col in EXTRA_COLUMNS:
        row[col] = None
    row["data_source"] = "live"
    row["funding_interval_hours"] = 8
    row.update(overrides)
    return row


class _FakeConn:
    """Read-only asyncpg connection double; rejects any non-SET-LOCAL write."""

    def __init__(
        self,
        *,
        sym_rows: list[dict[str, Any]] | None = None,
        co_rows: list[dict[str, Any]] | None = None,
        fetch_handler: Any = None,
        fetchrow_handler: Any = None,
    ):
        self.sym_rows = sym_rows if sym_rows is not None else []
        self.co_rows = co_rows if co_rows is not None else []
        self.fetch_handler = fetch_handler
        self.fetchrow_handler = fetchrow_handler
        self.transactions: list[tuple[str | None, bool | None]] = []
        self.queries: list[tuple[str, tuple[Any, ...]]] = []
        self._in_tx = False

    def is_in_transaction(self) -> bool:
        return self._in_tx

    @asynccontextmanager
    async def transaction(
        self, *, isolation: str | None = None, readonly: bool | None = None
    ):
        assert readonly is True, "integrity checks must be strictly read-only"
        self.transactions.append((isolation, readonly))
        self._in_tx = True
        try:
            yield self
        finally:
            self._in_tx = False

    async def execute(self, sql: str, *args: Any) -> None:
        assert self._in_tx, "execute must run inside read-only transaction"
        assert sql.startswith("SET LOCAL statement_timeout = "), (
            f"Unexpected write SQL in integrity check: {sql}"
        )
        self.queries.append((sql, args))

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        assert self._in_tx, "fetch must run inside read-only transaction"
        self.queries.append((sql, args))
        if "FROM public.bn_symbols" in sql:
            return list(self.sym_rows)
        if "FROM public.collection_modes" in sql:
            return list(self.co_rows)
        if self.fetch_handler is not None:
            result = self.fetch_handler(sql, args)
            if asyncio.iscoroutine(result):
                return await result
            return result
        return []

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        assert self._in_tx, "fetchrow must run inside read-only transaction"
        self.queries.append((sql, args))
        if self.fetchrow_handler is not None:
            result = self.fetchrow_handler(sql, args)
            if asyncio.iscoroutine(result):
                return await result
            return result
        return {"count": 0, "symbols": [], "minutes": []}


class _FakePool:
    def __init__(self, conn: _FakeConn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


class _FakeRedis:
    def __init__(self, *, fail: bool = False):
        self.fail = fail
        self.lists: dict[str, list[str]] = {}
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def lpush(self, key: str, value: str) -> int:
        self.calls.append(("lpush", (key, value)))
        if self.fail:
            raise RuntimeError("redis unavailable")
        items = self.lists.setdefault(key, [])
        items.insert(0, value)
        return len(items)

    async def ltrim(self, key: str, start: int, stop: int) -> None:
        self.calls.append(("ltrim", (key, start, stop)))
        if self.fail:
            raise RuntimeError("redis unavailable")
        items = self.lists.get(key, [])
        self.lists[key] = items[start : stop + 1]


class _FakeRedisClientWrapper:
    def __init__(self, inner: _FakeRedis):
        self._inner = inner

    def connection(self) -> _FakeRedis:
        return self._inner


# ---------------------------------------------------------------------------
# Pure unit tests (no DB required)
# ---------------------------------------------------------------------------


def test_constants_and_redis_key():
    assert INTEGRITY_REDIS_KEY == "integrity:runs"
    assert venue_cache_key(INTEGRITY_REDIS_KEY, "binance") == "binance:integrity:runs"
    assert INTEGRITY_MAX_RUNS == 96
    assert INTEGRITY_SCHEDULE_MINUTES == frozenset({2, 17, 32, 47})
    assert INTEGRITY_TOTAL_TIMEOUT_SECONDS == 25.0
    assert BINANCE_INTEGRITY_CHECKS == (
        "missing_candles",
        "missing_features",
        "bad_ohlc",
        "late_final",
        "missing_book",
        "missing_oi",
        "missing_ratio",
        "recompute",
    )
    assert LS_STATUS_COLUMNS == frozenset(
        {"account_ls_status", "top_position_ls_status", "top_account_ls_status"}
    )
    assert TIER_CHANGE_TOLERANCE == timedelta(minutes=20)
    assert NEW_ACTIVE_GRACE == timedelta(minutes=10)
    assert MAX_SYMBOLS == 20
    assert MAX_MINUTES == 10


def test_format_failure_sorts_deduplicates_and_caps_symbols_and_minutes():
    syms = [f"SYM{i:02d}-USDT-SWAP" for i in range(25)] + ["SYM00-USDT-SWAP"]
    mins = [WINDOW_START + timedelta(minutes=i) for i in range(15)] + [WINDOW_START]
    formatted = _format_failure(99, list(reversed(syms)), list(reversed(mins)))
    assert formatted is not None
    assert formatted["count"] == 99
    assert formatted["minute_count"] == 15
    assert len(formatted["symbols"]) == MAX_SYMBOLS
    assert formatted["symbols"][0] == "SYM00-USDT-SWAP"
    assert formatted["symbols"][-1] == "SYM19-USDT-SWAP"
    assert len(formatted["minutes"]) == MAX_MINUTES
    assert formatted["minutes"][0] == WINDOW_START.isoformat()
    assert formatted["minutes"][-1] == (WINDOW_START + timedelta(minutes=9)).isoformat()
    assert _format_failure(0, syms, mins) is None

    # SQL row with > MAX_MINUTES distinct minutes preserves exact uncapped minute_count
    from_row = _failure_from_row(
        {
            "count": 5080,
            "minute_count": 23,
            "symbols": syms[:MAX_SYMBOLS],
            "minutes": mins[:MAX_MINUTES],
        }
    )
    assert from_row is not None
    assert from_row["count"] == 5080
    assert from_row["minute_count"] == 23
    assert len(from_row["minutes"]) == MAX_MINUTES


def test_ci_backend_sh_runs_integrity_tests_in_backend_not_binance():
    ci_script = (Path(__file__).resolve().parents[1] / "ci" / "backend.sh").read_text()
    assert "[[ $item == tests/test_bn_integrity.py ]] && continue" in ci_script
    assert "--ignore=tests/test_bn_integrity.py" not in ci_script


async def test_timeout_recorded_as_timeout_error_and_skips_remaining(monkeypatch):
    conn = _FakeConn(
        sym_rows=[
            {
                "symbol": "BTC-USDT-SWAP",
                "onboard_at": WINDOW_START - timedelta(days=1),
                "first_seen_at": WINDOW_START - timedelta(days=1),
            }
        ]
    )
    pool = _FakePool(conn)
    ran: list[str] = []

    async def fake_run_single(name, p, scope, *, timeout_seconds, seed, meta=None):
        ran.append(name)
        if name == "missing_features":
            await asyncio.sleep(0.5)
        return None

    monkeypatch.setattr(bn_integrity, "_run_single_check", fake_run_single)

    result = await run_binance_integrity(pool, now=NOW, total_timeout=0.05)
    assert ran == ["missing_candles", "missing_features"]
    assert "missing_candles" not in result["errors"]
    assert result["errors"]["missing_features"] == "TimeoutError"
    for skipped in BINANCE_INTEGRITY_CHECKS[2:]:
        assert result["errors"][skipped] == "TimeoutError"
        assert result["durations_ms"][skipped] == 0.0
    assert set(result["durations_ms"]) == set(BINANCE_INTEGRITY_CHECKS)

    # Zero budget skips everything immediately without touching DB.
    conn_zero = _FakeConn()
    res_zero = await run_binance_integrity(
        _FakePool(conn_zero), now=NOW, total_timeout=0.0
    )
    assert conn_zero.queries == []
    assert all(
        res_zero["errors"][c] == "TimeoutError" for c in BINANCE_INTEGRITY_CHECKS
    )
    assert all(res_zero["durations_ms"][c] == 0.0 for c in BINANCE_INTEGRITY_CHECKS)


async def test_exception_recorded_without_crashing_other_checks(monkeypatch):
    conn = _FakeConn(
        sym_rows=[
            {
                "symbol": "BTC-USDT-SWAP",
                "onboard_at": WINDOW_START - timedelta(days=1),
                "first_seen_at": WINDOW_START - timedelta(days=1),
            }
        ]
    )
    pool = _FakePool(conn)

    async def fake_run_single(name, p, scope, *, timeout_seconds, seed, meta=None):
        if name == "bad_ohlc":
            raise RuntimeError("synthetic boom")
        if name == "missing_oi":
            return {
                "count": 2,
                "minute_count": 1,
                "symbols": ["BTC-USDT-SWAP"],
                "minutes": [WINDOW_START.isoformat()],
            }
        return None

    monkeypatch.setattr(bn_integrity, "_run_single_check", fake_run_single)

    result = await run_binance_integrity(pool, now=NOW)
    assert result["errors"] == {"bad_ohlc": "RuntimeError"}
    assert result["failures"] == {
        "missing_oi": {
            "count": 2,
            "minute_count": 1,
            "symbols": ["BTC-USDT-SWAP"],
            "minutes": [WINDOW_START.isoformat()],
        }
    }
    assert set(result["durations_ms"]) == set(BINANCE_INTEGRITY_CHECKS)


async def test_run_and_record_persists_redis_lpush_ltrim_and_validates_schema(
    monkeypatch,
):
    conn = _FakeConn()
    pool = _FakePool(conn)

    checked_min = datetime(2026, 12, 22, 11, 30, tzinfo=timezone.utc)

    async def fake_run_single(name, p, scope, *, timeout_seconds, seed, meta=None):
        if name == "missing_book":
            return {
                "count": 1,
                "minute_count": 1,
                "symbols": ["ETH-USDT-SWAP"],
                "minutes": [WINDOW_START.isoformat()],
            }
        if name == "recompute" and meta is not None:
            meta["recompute_minute"] = checked_min.isoformat()
            meta["recompute_rows"] = 512
        return None

    monkeypatch.setattr(bn_integrity, "_run_single_check", fake_run_single)

    # 1) Raw redis interface: lpush + ltrim 0 95 under "binance:integrity:runs"
    raw_redis = _FakeRedis()
    for i in range(INTEGRITY_MAX_RUNS + 4):
        record = await run_and_record_binance_integrity(
            pool,
            raw_redis,
            now=NOW + timedelta(minutes=i),
        )
    key = "binance:integrity:runs"
    assert key in raw_redis.lists
    assert len(raw_redis.lists[key]) == INTEGRITY_MAX_RUNS
    assert raw_redis.calls[-2][0] == "lpush"
    assert raw_redis.calls[-2][1][0] == key
    assert raw_redis.calls[-1] == ("ltrim", (key, 0, INTEGRITY_MAX_RUNS - 1))

    # Validate pushed JSON against backend.api.schemas.IntegrityRun
    parsed = IntegrityRun.model_validate_json(raw_redis.lists[key][0])
    assert parsed.checks == list(BINANCE_INTEGRITY_CHECKS)
    assert parsed.queue is None
    assert parsed.errors == {}
    assert parsed.recompute_minute == checked_min
    assert parsed.recompute_rows == 512
    assert parsed.failures == {
        "missing_book": {
            "count": 1,
            "minute_count": 1,
            "symbols": ["ETH-USDT-SWAP"],
            "minutes": [WINDOW_START.isoformat()],
        }
    }
    assert record["queue"] is None
    assert record["recompute_minute"] == checked_min.isoformat()
    assert record["recompute_rows"] == 512
    assert record["checks"] == list(BINANCE_INTEGRITY_CHECKS)
    assert json.loads(raw_redis.lists[key][0])["time"] == record["time"]

    # 2) RedisClient-style .connection() wrapper also works
    wrapped_inner = _FakeRedis()
    wrapped = _FakeRedisClientWrapper(wrapped_inner)
    await run_and_record_binance_integrity(pool, wrapped, now=NOW)
    assert len(wrapped_inner.lists[key]) == 1

    # 3) Redis outage never raises; returns record cleanly
    broken_redis = _FakeRedis(fail=True)
    fallback_record = await run_and_record_binance_integrity(
        pool, broken_redis, now=NOW
    )
    assert IntegrityRun.model_validate(fallback_record).checks == list(
        BINANCE_INTEGRITY_CHECKS
    )


async def test_tier_change_ls_status_tolerance_rules(monkeypatch):
    minute = datetime(2026, 12, 22, 11, 30, tzinfo=timezone.utc)
    scope = _build_scope(NOW, [], [])

    async def _run_case(
        *,
        stored_overrides: dict[str, Any],
        fresh_overrides: dict[str, Any],
        tier_change_symbols: list[str],
        tier_since: datetime | None,
    ) -> dict[str, Any] | None:
        stored_row = _sample_feature_row("BTC-USDT-SWAP", minute, **stored_overrides)

        def fetch_handler(sql: str, args: tuple[Any, ...]):
            if "SELECT DISTINCT time FROM bn.market_features_1m" in sql:
                return [{"time": minute}]
            if "SELECT * FROM bn.market_features_1m" in sql:
                return [stored_row]
            if "FROM public.bn_symbol_tier_changes" in sql:
                return [{"symbol": s} for s in tier_change_symbols]
            raise AssertionError(f"Unexpected SQL: {sql}")

        conn = _FakeConn(fetch_handler=fetch_handler)
        pool = _FakePool(conn)

        async def fake_load_minute(db, m, *, symbols=None):
            assert db is conn
            assert conn.is_in_transaction()
            assert conn.transactions == [("repeatable_read", True)]
            return {"BTC-USDT-SWAP": {"tier_since": tier_since}}

        def fake_build(sym, m, src, *, is_final):
            assert is_final is True
            return _sample_feature_row(sym, m, **fresh_overrides)

        monkeypatch.setattr(bn_integrity, "load_minute", fake_load_minute)
        monkeypatch.setattr(bn_integrity, "build_feature_row", fake_build)
        return await _check_recompute(pool, scope, timeout_seconds=5.0, seed=0)

    # 1) Only LS status differs + tier change within 20m -> ignored
    assert (
        await _run_case(
            stored_overrides={"account_ls_status": "VALID"},
            fresh_overrides={"account_ls_status": "STALE"},
            tier_change_symbols=["BTC-USDT-SWAP"],
            tier_since=minute - timedelta(days=2),
        )
        is None
    )

    # 2) Only LS status differs + bn_symbols.tier_since within ±20m -> ignored
    assert (
        await _run_case(
            stored_overrides={"top_position_ls_status": "VALID"},
            fresh_overrides={"top_position_ls_status": "STALE"},
            tier_change_symbols=[],
            tier_since=minute + timedelta(minutes=20),
        )
        is None
    )

    # 3) Only LS status differs, but tier change > 20m away -> NOT ignored
    far_fail = await _run_case(
        stored_overrides={"account_ls_status": "VALID"},
        fresh_overrides={"account_ls_status": "STALE"},
        tier_change_symbols=[],
        tier_since=minute - timedelta(minutes=21),
    )
    assert far_fail == {
        "count": 1,
        "minute_count": 1,
        "symbols": ["BTC-USDT-SWAP"],
        "minutes": [minute.isoformat()],
    }

    # 4) LS status AND non-LS column differ within 20m -> NOT ignored
    mixed_fail = await _run_case(
        stored_overrides={"account_ls_status": "VALID", "price_close": 100.5},
        fresh_overrides={"account_ls_status": "STALE", "price_close": 102.0},
        tier_change_symbols=["BTC-USDT-SWAP"],
        tier_since=minute - timedelta(minutes=5),
    )
    assert mixed_fail == {
        "count": 1,
        "minute_count": 1,
        "symbols": ["BTC-USDT-SWAP"],
        "minutes": [minute.isoformat()],
    }

    # 5) No candidate minutes -> passes cleanly
    empty_conn = _FakeConn(fetch_handler=lambda sql, args: [])
    assert (
        await _check_recompute(_FakePool(empty_conn), scope, timeout_seconds=5.0)
        is None
    )


async def test_recompute_logs_and_records_minute_and_rows_proof(monkeypatch):
    minute = datetime(2026, 12, 22, 11, 30, tzinfo=timezone.utc)
    rows = [
        _sample_feature_row("BTC-USDT-SWAP", minute),
        _sample_feature_row("ETH-USDT-SWAP", minute),
    ]

    def fetch_handler(sql: str, args: tuple[Any, ...]):
        if "SELECT DISTINCT time FROM bn.market_features_1m" in sql:
            return [{"time": minute}]
        if "SELECT * FROM bn.market_features_1m" in sql:
            return list(rows)
        if "FROM public.bn_symbol_tier_changes" in sql:
            return []
        return []

    conn = _FakeConn(fetch_handler=fetch_handler)
    pool = _FakePool(conn)

    async def fake_load_minute(db, m, *, symbols=None):
        return {s: {"tier_since": None} for s in (symbols or [])}

    monkeypatch.setattr(bn_integrity, "load_minute", fake_load_minute)
    monkeypatch.setattr(
        bn_integrity,
        "build_feature_row",
        lambda sym, m, src, *, is_final: _sample_feature_row(sym, m),
    )

    logged: list[tuple[str, dict[str, Any]]] = []

    class _FakeLog:
        def info(self, event: str, **kwargs: Any) -> None:
            logged.append((event, kwargs))

        def warning(self, event: str, **kwargs: Any) -> None:
            logged.append((event, kwargs))

    monkeypatch.setattr(bn_integrity, "log", _FakeLog())

    redis = _FakeRedis()
    record = await run_and_record_binance_integrity(pool, redis, now=NOW, seed=0)

    assert record["failures"] == {}
    assert record["errors"] == {}
    assert record["recompute_minute"] == minute.isoformat()
    assert record["recompute_rows"] == 2
    summary_events = [kw for ev, kw in logged if ev == "binance_integrity_summary"]
    assert len(summary_events) == 1
    assert summary_events[0]["recompute_minute"] == minute.isoformat()
    assert summary_events[0]["recompute_rows"] == 2

    parsed = IntegrityRun.model_validate_json(redis.lists["binance:integrity:runs"][0])
    assert parsed.recompute_minute == minute
    assert parsed.recompute_rows == 2


def test_scope_ignores_recently_active_and_clamps_to_live_start():
    sym_rows = [
        {
            "symbol": "OLD-USDT-SWAP",
            "onboard_at": WINDOW_START - timedelta(days=5),
            "first_seen_at": WINDOW_START - timedelta(days=5),
        },
        {
            "symbol": "RECENT-USDT-SWAP",
            "onboard_at": WINDOW_START - timedelta(days=5),
            "first_seen_at": NOW - timedelta(minutes=5),
        },
        {
            "symbol": "BOUNDARY-USDT-SWAP",
            "onboard_at": WINDOW_START - timedelta(days=5),
            "first_seen_at": NOW - timedelta(minutes=10),
        },
        {
            "symbol": "MIDONBOARD-USDT-SWAP",
            "onboard_at": WINDOW_START + timedelta(minutes=30, seconds=10),
            "first_seen_at": WINDOW_START - timedelta(hours=1),
        },
    ]
    scope = _build_scope(NOW, sym_rows, [])
    assert scope.start == WINDOW_START
    assert scope.end == WINDOW_END
    assert "RECENT-USDT-SWAP" not in scope.coin_starts
    assert scope.coin_starts["OLD-USDT-SWAP"] == WINDOW_START
    # BOUNDARY became active at 11:52:15 -> ceil_minute = 11:53 < 11:54 -> included!
    assert scope.coin_starts["BOUNDARY-USDT-SWAP"] == datetime(
        2026, 12, 22, 11, 53, tzinfo=timezone.utc
    )
    assert scope.coin_starts["MIDONBOARD-USDT-SWAP"] == WINDOW_START + timedelta(
        minutes=31
    )

    # Window never begins before LIVE_MINUTE_START
    early_now = LIVE_MINUTE_START + timedelta(minutes=20)
    early_scope = _build_scope(early_now, sym_rows[:1], [])
    assert early_scope.start == LIVE_MINUTE_START
    assert early_scope.end == LIVE_MINUTE_START + timedelta(minutes=12)


async def test_candles_only_checked_for_candles_only_and_excluded_from_book_oi_ratio():
    sym_rows = [
        {
            "symbol": "FULL-USDT-SWAP",
            "onboard_at": WINDOW_START - timedelta(days=1),
            "first_seen_at": WINDOW_START - timedelta(days=1),
        },
        {
            "symbol": "CO-USDT-SWAP",
            "onboard_at": WINDOW_START - timedelta(days=1),
            "first_seen_at": WINDOW_START - timedelta(days=1),
        },
    ]
    co_rows = [
        {
            "symbol": "CO-USDT-SWAP",
            "mode": "candles_only",
            "valid_from": WINDOW_START - timedelta(hours=1),
            "valid_to": None,
            "created_at": WINDOW_START - timedelta(hours=1),
            "note": "test",
        }
    ]
    scope = _build_scope(NOW, sym_rows, co_rows)

    # Two-step fast path: when all expected counts match, detail query is skipped.
    seen_candle_syms: list[str] = []
    candle_detail_called = False

    def candle_fetch(sql: str, args: tuple[Any, ...]):
        seen_candle_syms.extend(args[2])
        return [
            {"symbol": "FULL-USDT-SWAP", "cnt": 120},
            {"symbol": "CO-USDT-SWAP", "cnt": 120},
        ]

    def candle_fetchrow(sql: str, args: tuple[Any, ...]):
        nonlocal candle_detail_called
        candle_detail_called = True
        return {"count": 0, "symbols": [], "minutes": []}

    candle_conn = _FakeConn(
        fetch_handler=candle_fetch, fetchrow_handler=candle_fetchrow
    )
    assert (
        await _check_missing_candles(_FakePool(candle_conn), scope, timeout_seconds=5.0)
        is None
    )
    assert set(seen_candle_syms) == {"FULL-USDT-SWAP", "CO-USDT-SWAP"}
    assert candle_detail_called is False

    # For book / oi / ratio, CO-USDT-SWAP must NOT even be queried!
    for check_fn, expected_cnt in (
        (_check_missing_book, 120),
        (_check_missing_oi, 120),
        (_check_missing_ratio, 22),
    ):
        queried_syms: list[str] = []

        def count_fetch(sql: str, args: tuple[Any, ...], _cnt: int = expected_cnt):
            queried_syms.extend(args[2])
            return [{"symbol": "FULL-USDT-SWAP", "cnt": _cnt}]

        detail_hit = False

        def detail_fetchrow(sql: str, args: tuple[Any, ...]):
            nonlocal detail_hit
            detail_hit = True
            return {"count": 0, "symbols": [], "minutes": []}

        c = _FakeConn(fetch_handler=count_fetch, fetchrow_handler=detail_fetchrow)
        assert await check_fn(_FakePool(c), scope, timeout_seconds=5.0) is None
        assert queried_syms == ["FULL-USDT-SWAP"]
        assert detail_hit is False


# ---------------------------------------------------------------------------
# DB integration tests (require TEST_DATABASE_URL)
# ---------------------------------------------------------------------------


def _sym(tag: str) -> str:
    return f"BNI{tag.upper()}{uuid4().hex[:6].upper()}-USDT-SWAP"


@asynccontextmanager
async def _seeded_binance_integrity_db():
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    today = max(
        datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0),
        datetime(2026, 12, 22, 0, 0, tzinfo=timezone.utc),
    )
    now = today + timedelta(hours=12, minutes=2)
    end = now - timedelta(minutes=8)  # 11:54
    start = end - timedelta(hours=2)  # 09:54
    last_min = end - timedelta(minutes=1)  # 11:53
    recompute_min = today + timedelta(hours=11, minutes=30)  # in [10:47, 11:47]

    s_main = _sym("MAIN")
    s_co = _sym("CO")
    s_new = _sym("NEW")
    all_syms = [s_main, s_co, s_new]
    prev_active: list[str] = []

    try:
        async with pool.acquire() as conn:
            for script in MIGRATIONS:
                await conn.execute((SCRIPTS / script).read_text())

            # Temporarily isolate any pre-existing active symbols in shared CI DB.
            prev_active = [
                str(r["symbol"])
                for r in await conn.fetch(
                    "SELECT symbol FROM public.bn_symbols WHERE status = 'active'"
                )
            ]
            if prev_active:
                await conn.execute(
                    "UPDATE public.bn_symbols SET status = 'inactive' "
                    "WHERE symbol = ANY($1::text[])",
                    prev_active,
                )

            # Active collected coin, candles_only coin, and recently-active (<10m) coin
            for sym, first_seen, onboard in (
                (s_main, start, start),
                (s_co, start, start),
                (s_new, now - timedelta(minutes=5), now - timedelta(minutes=5)),
            ):
                await conn.execute(
                    "INSERT INTO public.bn_symbols ("
                    "symbol, binance_symbol, display_name, status, exchange_status, "
                    "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                    "ratio_tier, tier_since, updated_at"
                    ") VALUES ($1,$2,$3,'active','TRADING',$4,$5,$5,8,'fast',$6,$5)",
                    sym,
                    sym.replace("-USDT-SWAP", "USDT"),
                    sym.split("-")[0],
                    onboard,
                    first_seen,
                    start - timedelta(hours=2),
                )

            await conn.execute(
                "INSERT INTO public.collection_modes "
                "(symbol, mode, valid_from, valid_to, note) "
                "VALUES ($1, 'candles_only', $2, NULL, 'integrity-test-co')",
                s_co,
                start - timedelta(hours=1),
            )

            # 1m klines for s_main and s_co across [start, end)
            for sym in (s_main, s_co):
                await conn.execute(
                    "INSERT INTO public.bn_kline_1m ("
                    "time, symbol, open, high, low, close, volume, quote_volume, "
                    "trade_count, taker_buy_volume, taker_buy_quote_volume, source, "
                    "receipt_timestamp"
                    ") SELECT m, $1, 100, 101, 99, 100, 10, 1000, 20, 6, 600, "
                    "'ws', m + interval '61 seconds' "
                    "FROM generate_series($2::timestamptz, $3::timestamptz, "
                    "interval '1 minute') m",
                    sym,
                    start,
                    last_min,
                )

            # Book & OI for s_main only (s_co is candles_only and has zero rows)
            await conn.execute(
                "INSERT INTO public.bn_book_1m ("
                "time, symbol, event_time, receipt_timestamp, mid, "
                "bid_qty_px_10bps, ask_qty_px_10bps, bid_exhausted, ask_exhausted, "
                "depth_source, requested_levels, bids, asks"
                ") SELECT m, $1, m + interval '55 seconds', "
                "m + interval '56 seconds', 100, 40000, 30000, false, false, "
                "'rest_depth', 50, $4::jsonb, $5::jsonb "
                "FROM generate_series($2::timestamptz, $3::timestamptz, "
                "interval '1 minute') m",
                s_main,
                start,
                last_min,
                json.dumps([["99.95", "10"]]),
                json.dumps([["100.05", "10"]]),
            )

            await conn.execute(
                "INSERT INTO public.bn_open_interest ("
                "time, symbol, open_interest, event_time, receipt_timestamp"
                ") SELECT m, $1, 1000, m + interval '10 seconds', "
                "m + interval '15 seconds' "
                "FROM generate_series($2::timestamptz, $3::timestamptz, "
                "interval '1 minute') m",
                s_main,
                start,
                last_min,
            )

            # Mark prices for recompute_min and recompute_min - 1m
            await conn.execute(
                "INSERT INTO public.bn_mark_1m ("
                "time, symbol, mark_price, index_price, funding_rate_est, "
                "next_funding_time, event_time, receipt_timestamp"
                ") VALUES "
                "($1, $2, 100.1, 100.0, 0.0001, $3, $1 + interval '50 seconds', "
                "$1 + interval '51 seconds'), "
                "($4, $2, 100.0, 100.0, 0.0001, $3, $4 + interval '50 seconds', "
                "$4 + interval '51 seconds')",
                recompute_min,
                s_main,
                today + timedelta(hours=16),
                recompute_min - timedelta(minutes=1),
            )

            # 5m ratios (both metrics) for s_main across [09:55, 11:40]
            first_5m = start + timedelta(minutes=(5 - start.minute % 5) % 5)
            last_5m = today + timedelta(hours=11, minutes=40)
            for metric in ("global_account", "top_position"):
                await conn.execute(
                    "INSERT INTO public.bn_ratios_5m ("
                    "time, symbol, metric, ratio, long_share, short_share, "
                    "receipt_timestamp"
                    ") SELECT m, $1, $2, 1.2, 0.545, 0.455, m + interval '20 seconds' "
                    "FROM generate_series($3::timestamptz, $4::timestamptz, "
                    "interval '5 minutes') m",
                    s_main,
                    metric,
                    first_5m,
                    last_5m,
                )

            # Other 119 minutes in [start, end) stored as final backfill rows
            for sym in (s_main, s_co):
                await conn.execute(
                    "INSERT INTO bn.market_features_1m ("
                    "time, symbol, coverage, quality, age_seconds, source_flags, "
                    "is_final, data_source"
                    ") SELECT m, $1, 1.0, 1.0, 0, 31, TRUE, 'backfill' "
                    "FROM generate_series($2::timestamptz, $3::timestamptz, "
                    "interval '1 minute') m WHERE m <> $4::timestamptz",
                    sym,
                    start,
                    last_min,
                    recompute_min,
                )

        # Real live final rows for recompute_min via compute_and_store_minute
        await compute_and_store_minute(
            pool, recompute_min, final=True, symbols=[s_main, s_co]
        )

        yield {
            "pool": pool,
            "now": now,
            "start": start,
            "end": end,
            "recompute_min": recompute_min,
            "s_main": s_main,
            "s_co": s_co,
            "s_new": s_new,
        }
    finally:
        async with pool.acquire() as conn:
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            for tbl in (
                "bn.market_features_1m",
                "public.bn_kline_1m",
                "public.bn_book_1m",
                "public.bn_open_interest",
                "public.bn_mark_1m",
                "public.bn_ratios_5m",
                "public.collection_modes",
                "public.bn_symbol_tier_changes",
                "public.bn_symbols",
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE symbol = ANY($1::text[])",
                    all_syms,
                )
            if prev_active:
                await conn.execute(
                    "UPDATE public.bn_symbols SET status = 'active' "
                    "WHERE symbol = ANY($1::text[])",
                    prev_active,
                )
        await pool.close()


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)
@pytest.mark.parametrize("check", BINANCE_INTEGRITY_CHECKS)
async def test_db_integration_all_eight_checks_clean_and_violating(check: str):
    async with _seeded_binance_integrity_db() as env:
        pool = env["pool"]
        now = env["now"]
        recompute_min = env["recompute_min"]
        s_main = env["s_main"]
        target_min = recompute_min + timedelta(minutes=15)  # 11:45 (< 11:52 & != 11:30)
        ratio_target = recompute_min + timedelta(minutes=10)  # 11:40 (< 11:42)

        # Clean baseline: 0 failures, 0 errors, schema-valid record
        redis = _FakeRedis()
        clean_record = await run_and_record_binance_integrity(
            pool, redis, now=now, seed=1
        )
        assert clean_record["errors"] == {}
        assert clean_record["failures"] == {}
        assert clean_record["recompute_minute"] == recompute_min.isoformat()
        assert clean_record["recompute_rows"] == 2
        assert set(clean_record["durations_ms"]) == set(BINANCE_INTEGRITY_CHECKS)
        parsed_clean = IntegrityRun.model_validate(clean_record)
        assert parsed_clean.queue is None
        assert parsed_clean.recompute_minute == recompute_min
        assert parsed_clean.recompute_rows == 2

        dropped_constraints: list[tuple[str, str]] = []
        try:
            expected_min = target_min
            if check == "missing_candles":
                await pool.execute(
                    "DELETE FROM public.bn_kline_1m WHERE symbol = $1 AND time = $2",
                    s_main,
                    target_min,
                )
            elif check == "missing_features":
                await pool.execute(
                    "DELETE FROM bn.market_features_1m WHERE symbol = $1 AND time = $2",
                    s_main,
                    target_min,
                )
            elif check == "bad_ohlc":
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT conname, pg_get_constraintdef(oid) AS condef "
                        "FROM pg_constraint "
                        "WHERE conrelid = 'public.bn_kline_1m'::regclass "
                        "AND contype = 'c' "
                        "AND pg_get_constraintdef(oid) LIKE '%high >= open%'"
                    )
                    for row in rows:
                        conname = str(row["conname"])
                        condef = str(row["condef"])
                        await conn.execute(
                            "ALTER TABLE public.bn_kline_1m "
                            f'DROP CONSTRAINT "{conname}"'
                        )
                        dropped_constraints.append((conname, condef))
                    await conn.execute(
                        "UPDATE public.bn_kline_1m SET high = low - 1 "
                        "WHERE symbol = $1 AND time = $2",
                        s_main,
                        target_min,
                    )
            elif check == "late_final":
                await pool.execute(
                    "UPDATE bn.market_features_1m SET is_final = FALSE "
                    "WHERE symbol = $1 AND time = $2",
                    s_main,
                    target_min,
                )
            elif check == "missing_book":
                await pool.execute(
                    "DELETE FROM public.bn_book_1m WHERE symbol = $1 AND time = $2",
                    s_main,
                    target_min,
                )
            elif check == "missing_oi":
                await pool.execute(
                    "DELETE FROM public.bn_open_interest "
                    "WHERE symbol = $1 AND time = $2",
                    s_main,
                    target_min,
                )
            elif check == "missing_ratio":
                expected_min = ratio_target
                await pool.execute(
                    "DELETE FROM public.bn_ratios_5m "
                    "WHERE symbol = $1 AND time = $2 AND metric = 'top_position'",
                    s_main,
                    ratio_target,
                )
            elif check == "recompute":
                expected_min = recompute_min
                await pool.execute(
                    "UPDATE bn.market_features_1m SET price_close = price_close + 5 "
                    "WHERE symbol = $1 AND time = $2",
                    s_main,
                    recompute_min,
                )
            else:
                raise AssertionError(f"Unhandled check: {check}")

            bad = await run_binance_integrity(pool, now=now, seed=1)
            assert bad["errors"] == {}
            assert set(bad["failures"]) == {check}, bad
            assert bad["failures"][check] == {
                "count": 1,
                "minute_count": 1,
                "symbols": [s_main],
                "minutes": [expected_min.isoformat()],
            }
        finally:
            if dropped_constraints:
                async with pool.acquire() as conn:
                    if conn.is_in_transaction():
                        await conn.execute("ROLLBACK")
                    await conn.execute(
                        "UPDATE public.bn_kline_1m SET high = 101 "
                        "WHERE symbol = $1 AND time = $2",
                        s_main,
                        target_min,
                    )
                    for conname, condef in dropped_constraints:
                        await conn.execute(
                            f"ALTER TABLE public.bn_kline_1m ADD CONSTRAINT "
                            f'"{conname}" {condef}'
                        )


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)
async def test_db_integration_recompute_tier_change_tolerance():
    async with _seeded_binance_integrity_db() as env:
        pool = env["pool"]
        now = env["now"]
        recompute_min = env["recompute_min"]
        s_main = env["s_main"]

        # Mutate only account_ls_status on stored final live row
        await pool.execute(
            "UPDATE bn.market_features_1m SET account_ls_status = 'STALE' "
            "WHERE symbol = $1 AND time = $2",
            s_main,
            recompute_min,
        )

        # Tier change within ±20m -> LS-status-only diff ignored
        await pool.execute(
            "INSERT INTO public.bn_symbol_tier_changes (symbol, changed_at, tier) "
            "VALUES ($1, $2, 'fast')",
            s_main,
            recompute_min + timedelta(minutes=10),
        )
        within = await run_binance_integrity(pool, now=now, seed=1)
        assert within["errors"] == {}
        assert within["failures"] == {}

        # Tier change > 20m away -> NOT ignored
        await pool.execute(
            "UPDATE public.bn_symbol_tier_changes SET changed_at = $2 "
            "WHERE symbol = $1",
            s_main,
            recompute_min + timedelta(minutes=25),
        )
        outside = await run_binance_integrity(pool, now=now, seed=1)
        assert outside["errors"] == {}
        assert outside["failures"] == {
            "recompute": {
                "count": 1,
                "minute_count": 1,
                "symbols": [s_main],
                "minutes": [recompute_min.isoformat()],
            }
        }

        # Tier change back within ±20m, but non-LS column also differs -> NOT ignored
        await pool.execute(
            "UPDATE public.bn_symbol_tier_changes SET changed_at = $2 "
            "WHERE symbol = $1",
            s_main,
            recompute_min + timedelta(minutes=10),
        )
        await pool.execute(
            "UPDATE bn.market_features_1m SET price_close = price_close + 2 "
            "WHERE symbol = $1 AND time = $2",
            s_main,
            recompute_min,
        )
        mixed = await run_binance_integrity(pool, now=now, seed=1)
        assert mixed["errors"] == {}
        assert mixed["failures"] == {
            "recompute": {
                "count": 1,
                "minute_count": 1,
                "symbols": [s_main],
                "minutes": [recompute_min.isoformat()],
            }
        }

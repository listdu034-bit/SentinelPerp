"""DB integration tests for Step S1 Binance symbol catalog and CLI."""

from __future__ import annotations

import io
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from backend.binance import discovery as bn_discovery
from backend.binance.discovery import PartialCatalogError, refresh
from backend.binance.http import BinanceHttpClient
from backend.binance.symbols_cli import run_cli

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)


def _bn_info(
    symbol: str,
    base: str | None = None,
    *,
    status: str = "TRADING",
    onboard: int = 1700000000000,
    with_filters: bool = True,
) -> dict:
    if base is None:
        base = symbol.removesuffix("USDT")
    filters = (
        [
            {"filterType": "PRICE_FILTER", "tickSize": "0.001"},
            {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "1"},
            {"filterType": "MIN_NOTIONAL", "notional": "5"},
        ]
        if with_filters
        else []
    )
    return {
        "symbol": symbol,
        "baseAsset": base,
        "quoteAsset": "USDT",
        "marginAsset": "USDT",
        "contractType": "PERPETUAL",
        "underlyingType": "COIN",
        "status": status,
        "onboardDate": onboard,
        "filters": filters,
    }


def _fixture(count: int = 305):
    """Build >= 300 active symbols plus excluded/settling/Chinese/alias fixtures."""
    symbols = [
        _bn_info("BTCUSDT"),
        _bn_info("1000PEPEUSDT"),
        _bn_info("RAYSOLUSDT"),
        _bn_info("币安人生USDT", "币安人生"),
        _bn_info("NOFILTERUSDT", with_filters=False),
        # Non-eligible / excluded entries mixed into exchangeInfo
        _bn_info("XAUTUSDT"),
        _bn_info("OLUSDT", status="SETTLING"),
    ]
    for i in range(count - 5):
        symbols.append(_bn_info(f"COIN{i:03d}USDT"))

    active_syms = [
        s["symbol"]
        for s in symbols
        if s["status"] == "TRADING" and s["symbol"] != "XAUTUSDT"
    ]
    # Cover >= 90% of active coins; leave 1000PEPEUSDT absent to test 8h default.
    funding = [
        {
            "symbol": sym,
            "fundingIntervalHours": 4 if sym == "BTCUSDT" else 8,
            "adjustedFundingRateCap": "0.02",
            "adjustedFundingRateFloor": "-0.02",
        }
        for sym in active_syms
        if sym != "1000PEPEUSDT"
    ]
    tickers = [
        {"symbol": sym, "quoteVolume": str(Decimal(1_000_000 - idx * 100))}
        for idx, sym in enumerate(active_syms)
    ]
    marks = []
    for sym in active_syms:
        if sym == "BTCUSDT":
            price = "100000.0"
        elif sym == "1000PEPEUSDT":
            price = "0.01001"
        else:
            price = "3.00"
        marks.append({"symbol": sym, "markPrice": price})

    okx_insts = [
        {
            "instId": "BTC-USDT-SWAP",
            "state": "live",
            "ctType": "linear",
            "settleCcy": "USDT",
            "instCategory": "1",
        },
        {
            "instId": "PEPE-USDT-SWAP",
            "state": "live",
            "ctType": "linear",
            "settleCcy": "USDT",
            "instCategory": "1",
        },
        {
            "instId": "RAY-USDT-SWAP",
            "state": "live",
            "ctType": "linear",
            "settleCcy": "USDT",
            "instCategory": "1",
        },
        {
            "instId": "OKB-USDT-SWAP",
            "state": "live",
            "ctType": "linear",
            "settleCcy": "USDT",
            "instCategory": "1",
        },
    ]
    okx_tickers = [
        {"instId": "BTC-USDT-SWAP", "last": "100000.0"},
        {"instId": "PEPE-USDT-SWAP", "last": "0.00001"},
        {"instId": "RAY-USDT-SWAP", "last": "3.00"},
        {"instId": "OKB-USDT-SWAP", "last": "50.00"},
    ]
    return symbols, funding, tickers, marks, okx_insts, okx_tickers


def _mock_client(symbols, funding, tickers, marks) -> BinanceHttpClient:
    payloads = {
        "/fapi/v1/exchangeInfo": {"symbols": symbols},
        "/fapi/v1/fundingInfo": funding,
        "/fapi/v1/ticker/24hr": tickers,
        "/fapi/v1/premiumIndex": marks,
    }

    async def transport(url, params=None, timeout=15.0):
        for path, body in payloads.items():
            if url.endswith(path):
                return SimpleNamespace(
                    status=200, headers={}, json=AsyncMock(return_value=body)
                )
        raise AssertionError(f"Unexpected URL {url}")

    return BinanceHttpClient("https://fapi.binance.com", transport=transport)


@asynccontextmanager
async def _isolated_pool():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "bn_sym_" + uuid4().hex
    pool = None
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(f"SET search_path TO {schema},public")
        await admin.execute((SCRIPTS / "migrate_bn_symbols.sql").read_text())
        pool = await asyncpg.create_pool(
            dsn,
            min_size=1,
            max_size=3,
            server_settings={"search_path": f"{schema},public"},
        )
        yield pool, schema
    finally:
        if pool is not None:
            await pool.close()
        await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await admin.close()


async def test_bn_symbols_migration_roundtrip():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    schema = "bn_mig_" + uuid4().hex
    mig_sql = (SCRIPTS / "migrate_bn_symbols.sql").read_text()
    rb_sql = (SCRIPTS / "rollback_bn_symbols.sql").read_text()
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema},public")
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)  # idempotent

        # CHECK constraint rejects invalid symbol IDs
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_symbols ("
                "symbol, binance_symbol, display_name, status, exchange_status, "
                "first_seen_at, last_seen_at, ratio_tier, tier_since, updated_at"
                ") VALUES ("
                "'bad_id', 'BADUSDT', 'BAD', 'active', 'TRADING', "
                "$1, $1, 'slow', $1, $1)",
                T0,
            )

        await conn.execute(rb_sql)
        await conn.execute(rb_sql)  # idempotent rollback
        reg_sym = await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_symbols")
        reg_tier = await conn.fetchval(
            "SELECT to_regclass($1)", f"{schema}.bn_symbol_tier_changes"
        )
        assert reg_sym is None
        assert reg_tier is None
        await conn.execute(mig_sql)
        reg_after = await conn.fetchval(
            "SELECT to_regclass($1)", f"{schema}.bn_symbols"
        )
        assert reg_after is not None
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_discovery_first_unchanged_tiers_delist_relist_and_okx_fail():
    symbols, funding, tickers, marks, okx_insts, okx_tickers = _fixture(305)

    async def okx_ok():
        return okx_insts, okx_tickers

    async with _isolated_pool() as (pool, _):
        # 1) First run
        r1 = await refresh(
            pool,
            _mock_client(symbols, funding, tickers, marks),
            okx_ok,
            now=T0,
            fast_limit=10,
            hard_cap=12,
        )
        assert r1.active_count == 305
        assert r1.excluded_count == 1
        assert r1.added == 305
        assert r1.fast_count == 10
        assert r1.slow_count == 295
        assert r1.okx_matched_count == 3
        assert r1.okx_unmatched == ["OKB-USDT-SWAP"]

        async with pool.acquire() as conn:
            btc = await conn.fetchrow(
                "SELECT * FROM bn_symbols WHERE symbol='BTC-USDT-SWAP'"
            )
            pepe = await conn.fetchrow(
                "SELECT * FROM bn_symbols WHERE symbol='1000PEPE-USDT-SWAP'"
            )
            cn = await conn.fetchrow(
                "SELECT * FROM bn_symbols WHERE symbol='BIANRENSHENG-USDT-SWAP'"
            )
            nofilt = await conn.fetchrow(
                "SELECT * FROM bn_symbols WHERE symbol='NOFILTER-USDT-SWAP'"
            )
            tier_count_1 = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )

        assert btc["funding_interval_hours"] == 4
        assert btc["funding_cap"] == Decimal("0.02")
        assert btc["funding_floor"] == Decimal("-0.02")
        assert btc["tick_size"] == Decimal("0.001")
        assert btc["quote_volume_24h"] == Decimal("1000000")
        assert btc["first_seen_at"] == T0
        assert btc["onboard_at"].tzinfo is not None
        assert pepe["funding_interval_hours"] == 8
        assert pepe["funding_cap"] is None
        assert pepe["okx_symbol"] == "PEPE-USDT-SWAP"
        assert pepe["okx_price_mult"] == 1000
        assert cn["display_name"] == "币安人生"
        assert nofilt["tick_size"] is None
        assert nofilt["min_notional"] is None
        assert tier_count_1 == 305

        # 2) Unchanged second run with moved price: reports unchanged and updates diff
        t1 = T0 + timedelta(minutes=5)
        moved_marks = [
            {"symbol": "BTCUSDT", "markPrice": "100150.0"}
            if m["symbol"] == "BTCUSDT"
            else m
            for m in marks
        ]
        r2 = await refresh(
            pool,
            _mock_client(symbols, funding, tickers, moved_marks),
            okx_ok,
            now=t1,
            fast_limit=10,
            hard_cap=12,
        )
        assert r2.unchanged == 305
        assert r2.added == 0
        assert r2.promoted == 0
        assert r2.removed == 0

        async with pool.acquire() as conn:
            btc2 = await conn.fetchrow(
                "SELECT * FROM bn_symbols WHERE symbol='BTC-USDT-SWAP'"
            )
            tier_count_2 = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )
        assert btc2["first_seen_at"] == T0
        assert btc2["tier_since"] == T0
        assert btc2["okx_checked_at"] == t1
        assert btc2["okx_price_diff_bps"] == pytest.approx(15.0)
        assert btc2["last_seen_at"] == t1
        assert btc2["updated_at"] == t1
        assert tier_count_2 == 305

        # 2b) Single coin missing from good fundingInfo & ticker/24hr keeps stored
        t1a = T0 + timedelta(minutes=7)
        funding_missing_btc = [f for f in funding if f["symbol"] != "BTCUSDT"]
        tickers_missing_btc = [t for t in tickers if t["symbol"] != "BTCUSDT"]
        r2b = await refresh(
            pool,
            _mock_client(
                symbols, funding_missing_btc, tickers_missing_btc, moved_marks
            ),
            okx_ok,
            now=t1a,
            fast_limit=10,
            hard_cap=12,
        )
        assert r2b.unchanged == 305
        async with pool.acquire() as conn:
            btc2b = await conn.fetchrow(
                "SELECT funding_interval_hours, funding_cap, funding_floor, "
                "quote_volume_24h FROM bn_symbols WHERE symbol='BTC-USDT-SWAP'"
            )
        assert btc2b["funding_interval_hours"] == 4
        assert btc2b["funding_cap"] == Decimal("0.02")
        assert btc2b["funding_floor"] == Decimal("-0.02")
        assert btc2b["quote_volume_24h"] == Decimal("1000000")

        # 3) OKX failure and empty premiumIndex both preserve stored okx_* fields
        t1b = T0 + timedelta(minutes=10)

        async def okx_broken():
            raise RuntimeError("OKX timeout")

        r_okx_fail = await refresh(
            pool,
            _mock_client(symbols, funding, tickers, moved_marks),
            okx_broken,
            now=t1b,
            fast_limit=10,
            hard_cap=12,
        )
        assert r_okx_fail.okx_available is False

        t1c = T0 + timedelta(minutes=12)
        await refresh(
            pool,
            _mock_client(symbols, funding, tickers, []),
            okx_ok,
            now=t1c,
            fast_limit=10,
            hard_cap=12,
        )
        async with pool.acquire() as conn:
            pepe_keep = await conn.fetchrow(
                "SELECT okx_symbol, okx_price_mult, okx_checked_at "
                "FROM bn_symbols WHERE symbol='1000PEPE-USDT-SWAP'"
            )
        assert pepe_keep["okx_symbol"] == "PEPE-USDT-SWAP"
        assert pepe_keep["okx_price_mult"] == 1000
        assert pepe_keep["okx_checked_at"] == t1a

        # 3b) Short fundingInfo / ticker/24hr aborts without modifying stored rows
        short_f = funding[:10]
        with pytest.raises(PartialCatalogError):
            await refresh(
                pool,
                _mock_client(symbols, short_f, tickers, moved_marks),
                okx_ok,
                now=t1c + timedelta(minutes=1),
                fast_limit=10,
                hard_cap=12,
            )
        async with pool.acquire() as conn:
            btc_after_abort = await conn.fetchrow(
                "SELECT last_seen_at FROM bn_symbols WHERE symbol='BTC-USDT-SWAP'"
            )
        assert btc_after_abort["last_seen_at"] == t1c

        # 4) Intraday promotion + daily demotion recorded in bn_symbol_tier_changes
        t2 = T0 + timedelta(minutes=15)
        boosted_tickers = [
            {"symbol": "COIN200USDT", "quoteVolume": "9999999"}
            if t["symbol"] == "COIN200USDT"
            else t
            for t in tickers
        ]
        r3 = await refresh(
            pool,
            _mock_client(symbols, funding, boosted_tickers, marks),
            okx_ok,
            now=t2,
            daily=False,
            fast_limit=10,
            hard_cap=12,
        )
        assert r3.promoted == 1
        assert r3.demoted == 0
        assert r3.fast_count == 11

        t3 = T0 + timedelta(days=1)
        r4 = await refresh(
            pool,
            _mock_client(symbols, funding, boosted_tickers, marks),
            okx_ok,
            now=t3,
            daily=True,
            fast_limit=10,
            hard_cap=12,
        )
        assert r4.demoted == 1
        assert r4.fast_count == 10

        async with pool.acquire() as conn:
            history = await conn.fetch(
                "SELECT changed_at, tier, rank, quote_volume_24h "
                "FROM bn_symbol_tier_changes "
                "WHERE symbol='COIN200-USDT-SWAP' ORDER BY changed_at"
            )
        assert len(history) == 2
        assert history[0]["changed_at"] == T0
        assert history[0]["tier"] == "slow"
        assert history[1]["changed_at"] == t2
        assert history[1]["tier"] == "fast"
        assert history[1]["rank"] == 1
        assert history[1]["quote_volume_24h"] == Decimal("9999999")

        # 5) Delist (SETTLING + missing) -> inactive_at set once -> relist
        t4 = T0 + timedelta(days=1, hours=1)
        delist_symbols = [
            _bn_info("COIN050USDT", status="SETTLING")
            if s["symbol"] == "COIN050USDT"
            else s
            for s in symbols
            if s["symbol"] != "COIN051USDT"
        ]
        r5 = await refresh(
            pool,
            _mock_client(delist_symbols, funding, boosted_tickers, marks),
            okx_ok,
            now=t4,
            fast_limit=10,
            hard_cap=12,
        )
        assert r5.removed == 2

        t5 = T0 + timedelta(days=1, hours=2)
        await refresh(
            pool,
            _mock_client(delist_symbols, funding, boosted_tickers, marks),
            okx_ok,
            now=t5,
            fast_limit=10,
            hard_cap=12,
        )
        async with pool.acquire() as conn:
            c50 = await conn.fetchrow(
                "SELECT status, exchange_status, inactive_at "
                "FROM bn_symbols WHERE symbol='COIN050-USDT-SWAP'"
            )
            c51 = await conn.fetchrow(
                "SELECT status, exchange_status, inactive_at "
                "FROM bn_symbols WHERE symbol='COIN051-USDT-SWAP'"
            )
        assert c50["status"] == "inactive"
        assert c50["exchange_status"] == "SETTLING"
        assert c50["inactive_at"] == t4  # set once, not overwritten at t5
        assert c51["status"] == "inactive"
        assert c51["exchange_status"] == "MISSING"
        assert c51["inactive_at"] == t4

        # Relist COIN050USDT -> active, inactive_at NULL, same ID and first_seen_at
        t6 = T0 + timedelta(days=1, hours=3)
        relist_symbols = [
            _bn_info("COIN050USDT", status="TRADING")
            if s["symbol"] == "COIN050USDT"
            else s
            for s in delist_symbols
        ]
        r6 = await refresh(
            pool,
            _mock_client(relist_symbols, funding, boosted_tickers, marks),
            okx_ok,
            now=t6,
            fast_limit=10,
            hard_cap=12,
        )
        assert r6.relisted == 1
        async with pool.acquire() as conn:
            c50_back = await conn.fetchrow(
                "SELECT symbol, status, exchange_status, first_seen_at, inactive_at "
                "FROM bn_symbols WHERE binance_symbol='COIN050USDT'"
            )
        assert c50_back["symbol"] == "COIN050-USDT-SWAP"
        assert c50_back["status"] == "active"
        assert c50_back["exchange_status"] == "TRADING"
        assert c50_back["first_seen_at"] == T0
        assert c50_back["inactive_at"] is None


async def test_discovery_transaction_rollback_on_error(monkeypatch):
    symbols, funding, tickers, marks, okx_insts, okx_tickers = _fixture(305)

    async def okx_ok():
        return okx_insts, okx_tickers

    async with _isolated_pool() as (pool, _):

        class _FailingConn:
            def __init__(self, inner):
                self._inner = inner

            def transaction(self):
                return self._inner.transaction()

            async def fetch(self, sql, *args):
                return await self._inner.fetch(sql, *args)

            async def execute(self, sql, *args):
                if "INSERT INTO bn_symbol_tier_changes" in sql:
                    raise RuntimeError("simulated mid-transaction failure")
                return await self._inner.execute(sql, *args)

        class _FailingPool:
            @asynccontextmanager
            async def acquire(self):
                async with pool.acquire() as inner:
                    yield _FailingConn(inner)

        with pytest.raises(RuntimeError, match="simulated mid-transaction failure"):
            await refresh(
                _FailingPool(),
                _mock_client(symbols, funding, tickers, marks),
                okx_ok,
                now=T0,
            )

        async with pool.acquire() as conn:
            sym_cnt = await conn.fetchval("SELECT count(*) FROM bn_symbols")
            tier_cnt = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )
            assert sym_cnt == 0
            assert tier_cnt == 0

        # Unexpected exception while parsing one coin's filters mid-loop rolls back all
        orig_extract = bn_discovery.extract_filters
        seen = 0

        def _boom_on_100th(info):
            nonlocal seen
            seen += 1
            if seen == 100:
                raise KeyError("unexpected filter parse error")
            return orig_extract(info)

        monkeypatch.setattr(bn_discovery, "extract_filters", _boom_on_100th)
        with pytest.raises(KeyError, match="unexpected filter parse error"):
            await refresh(
                pool,
                _mock_client(symbols, funding, tickers, marks),
                okx_ok,
                now=T0,
            )
        async with pool.acquire() as conn:
            sym_cnt = await conn.fetchval("SELECT count(*) FROM bn_symbols")
            tier_cnt = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )
            assert sym_cnt == 0
            assert tier_cnt == 0


async def test_cli_dry_run_writes_nothing_and_apply_writes():
    symbols, funding, tickers, marks, okx_insts, okx_tickers = _fixture(305)

    async def okx_ok():
        return okx_insts, okx_tickers

    async with _isolated_pool() as (pool, _):
        # Default CLI invocation is dry run: prints summary and writes nothing
        buf = io.StringIO()
        report = await run_cli(
            [],
            pool=pool,
            client=_mock_client(symbols, funding, tickers, marks),
            okx_source=okx_ok,
            now=T0,
            stdout=buf,
        )
        output = buf.getvalue()
        assert report.dry_run is True
        assert "DRY RUN (no writes)" in output
        assert "Active: 305 | Excluded: 1" in output
        assert "BIANRENSHENG-USDT-SWAP" in output
        assert "OKX matched: 3" in output
        assert "OKB-USDT-SWAP" in output

        async with pool.acquire() as conn:
            sym_cnt = await conn.fetchval("SELECT count(*) FROM bn_symbols")
            tier_cnt = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )
            assert sym_cnt == 0
            assert tier_cnt == 0

        # --apply persists rows
        buf_apply = io.StringIO()
        applied = await run_cli(
            ["--apply"],
            pool=pool,
            client=_mock_client(symbols, funding, tickers, marks),
            okx_source=okx_ok,
            now=T0,
            stdout=buf_apply,
        )
        assert applied.dry_run is False
        assert "APPLIED" in buf_apply.getvalue()
        async with pool.acquire() as conn:
            sym_cnt = await conn.fetchval("SELECT count(*) FROM bn_symbols")
            tier_cnt = await conn.fetchval(
                "SELECT count(*) FROM bn_symbol_tier_changes"
            )
            assert sym_cnt == 305
            assert tier_cnt == 305

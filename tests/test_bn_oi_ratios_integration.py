"""DB integration tests for Step S3 Binance OI and 5m ratio tables."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from cryptofeed.backends.backend import finish_writers

from backend.binance.ingest import (
    BnOpenInterestWriter,
    BnRatio5mWriter,
    OpenInterestRow,
    Ratio5mRow,
)
from backend.binance.oi_ratios import (
    HOT_LANE_LIMIT,
    HOT_MOVERS_LIMIT,
    HOT_SIGNAL_LOOKBACK,
    HOT_SYMBOLS_SQL,
    Ratio5mCollector,
)
from backend.binance.rest import BinanceRestClient
from tests.bn_http_fake import FakeHttpSession, json_response

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
RECEIPT = T0 + timedelta(seconds=25)


@asynccontextmanager
async def _isolated_pool():
    dsn = os.environ["TEST_DATABASE_URL"]
    admin = await asyncpg.connect(dsn)
    schema = "bn_oi_" + uuid4().hex
    pool = None
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")
        await admin.execute(f"SET search_path TO {schema}")
        await admin.execute((SCRIPTS / "migrate_bn_oi_ratios.sql").read_text())
        pool = await asyncpg.create_pool(
            dsn, min_size=1, max_size=3, server_settings={"search_path": schema}
        )
        yield pool, schema
    finally:
        if pool is not None:
            await pool.close()
        await admin.execute("SET search_path TO public")
        await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await admin.close()


async def test_bn_oi_ratios_migration_roundtrip_and_checks():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    schema = "bn_oi_mig_" + uuid4().hex
    mig = (SCRIPTS / "migrate_bn_oi_ratios.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_oi_ratios.sql").read_text()
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent

        # CHECK rejects unaligned OI minute and negative OI
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_open_interest VALUES ($1,$2,$3,$4,$5)",
                T0 + timedelta(seconds=1),
                "BTC-USDT-SWAP",
                Decimal("10"),
                T0,
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_open_interest VALUES ($1,$2,$3,$4,$5)",
                T0,
                "BTC-USDT-SWAP",
                Decimal("-1"),
                T0,
                RECEIPT,
            )

        # CHECK rejects non-5m aligned ratio, bad metric, ratio <= 0, share > 1
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_ratios_5m VALUES ($1,$2,$3,$4,$5,$6,$7)",
                T0 + timedelta(minutes=1),
                "BTC-USDT-SWAP",
                "global_account",
                Decimal("1.5"),
                Decimal("0.6"),
                Decimal("0.4"),
                RECEIPT,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn_ratios_5m VALUES ($1,$2,$3,$4,$5,$6,$7)",
                T0,
                "BTC-USDT-SWAP",
                "global_account",
                Decimal("0"),
                Decimal("0.6"),
                Decimal("0.4"),
                RECEIPT,
            )

        await conn.execute(rb)
        await conn.execute(rb)  # idempotent rollback
        assert (
            await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_open_interest")
            is None
        )
        assert (
            await conn.fetchval("SELECT to_regclass($1)", f"{schema}.bn_ratios_5m")
            is None
        )
        await conn.execute(mig)
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_bn_oi_ratios_writers_conflicts_and_lateral_probe():
    async with _isolated_pool() as (pool, _):
        oi_w = BnOpenInterestWriter(pool, batch_interval=0.01)
        r_w = BnRatio5mWriter(pool, batch_interval=0.01)
        async with asyncio.TaskGroup() as tg:
            oi_w.start_writer(tg, name="test-oi", owner="t", shared=True)
            r_w.start_writer(tg, name="test-ratios", owner="t", shared=True)

            await oi_w.write(
                OpenInterestRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    open_interest=Decimal("100.123456"),
                    event_time=T0 - timedelta(seconds=10),
                    receipt_timestamp=RECEIPT,
                )
            )
            # Duplicate PK -> ignored (first write wins)
            await oi_w.write(
                OpenInterestRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    open_interest=Decimal("999.999"),
                    event_time=T0,
                    receipt_timestamp=RECEIPT,
                )
            )
            await r_w.write(
                Ratio5mRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    metric="global_account",
                    ratio=Decimal("1.8105"),
                    long_share=Decimal("0.6442"),
                    short_share=Decimal("0.3558"),
                    receipt_timestamp=RECEIPT,
                )
            )
            await r_w.write(
                Ratio5mRow(
                    time=T0,
                    symbol="BTC-USDT-SWAP",
                    metric="global_account",
                    ratio=Decimal("9.9999"),
                    long_share=Decimal("0.9"),
                    short_share=Decimal("0.1"),
                    receipt_timestamp=RECEIPT,
                )
            )
            await finish_writers([oi_w, r_w], deadline=5.0)

        assert oi_w.stats.written == 1
        assert oi_w.stats.conflicts == 1
        assert r_w.stats.written == 1
        assert r_w.stats.conflicts == 1

        async with pool.acquire() as conn:
            oi_row = await conn.fetchrow("SELECT * FROM bn_open_interest")
            r_row = await conn.fetchrow("SELECT * FROM bn_ratios_5m")
        assert oi_row["open_interest"] == Decimal("100.123456")
        assert r_row["ratio"] == Decimal("1.8105")

        # LATERAL probe + startup last-poll seed work against real DB
        client = BinanceRestClient(
            "https://fapi.binance.com",
            session=FakeHttpSession(lambda m, u, kw: json_response(200, [])),
        )
        try:
            rc = Ratio5mCollector(pool, client, r_w, lambda: [])
            await rc._load_latest(
                ["BTC-USDT-SWAP", "ETH-USDT-SWAP"], since=T0 - timedelta(hours=1)
            )
            assert rc._db_latest == {("BTC-USDT-SWAP", "global_account"): T0}
            await rc._seed_last_polled(T0 + timedelta(minutes=10))
            assert rc._last_polled_seeded is True
            assert rc._last_polled == {"BTC-USDT-SWAP": T0}
            # Bounded 2h query ignores receipts older than 2 hours
            rc_old = Ratio5mCollector(pool, client, r_w, lambda: [])
            await rc_old._seed_last_polled(T0 + timedelta(hours=3))
            assert rc_old._last_polled == {}
        finally:
            await client.close()


async def test_bn_top_account_ratio_migration_view_and_rollback():
    """Verify top_account CHECK, bn.long_short_ratios mapping, and safe rollback."""
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    mig = (SCRIPTS / "migrate_bn_top_account_ratio.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_top_account_ratio.sql").read_text()
    sym = f"TA{uuid4().hex[:8].upper()}-USDT-SWAP"
    try:
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent

        await conn.execute(
            "INSERT INTO public.bn_ratios_5m "
            "(time, symbol, metric, ratio, long_share, short_share, receipt_timestamp) "
            "VALUES ($1, $2, 'top_account', 1.42, 0.587, 0.413, $3)",
            T0,
            sym,
            RECEIPT,
        )
        view_row = await conn.fetchrow(
            "SELECT metric, ratio FROM bn.long_short_ratios "
            "WHERE symbol = $1 AND time = $2",
            sym,
            T0,
        )
        assert view_row is not None
        assert view_row["metric"] == "top_accounts"
        assert view_row["ratio"] == Decimal("1.42")

        # Safe rollback preserves existing top_account row (NOT VALID CHECK)
        await conn.execute(rb)
        preserved = await conn.fetchval(
            "SELECT count(*) FROM public.bn_ratios_5m "
            "WHERE symbol = $1 AND metric = 'top_account'",
            sym,
        )
        assert preserved == 1

        # New top_account inserts are rejected while rolled back
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1, $2, 'top_account', 1.1, 0.52, 0.48, $3)",
                T0 + timedelta(minutes=5),
                sym,
                RECEIPT + timedelta(minutes=5),
            )

        # Clean remigrate restores 3-metric CHECK and view mapping
        await conn.execute(mig)
        view_after = await conn.fetchrow(
            "SELECT metric, ratio FROM bn.long_short_ratios "
            "WHERE symbol = $1 AND time = $2",
            sym,
            T0,
        )
        assert view_after is not None
        assert view_after["metric"] == "top_accounts"
    finally:
        await conn.execute(mig)
        await conn.execute("DELETE FROM public.bn_ratios_5m WHERE symbol = $1", sym)
        await conn.close()


async def test_hot_symbols_sql_priority_dedupe_and_cap():
    """Verify HOT_SYMBOLS_SQL orders R1/R2/R3 -> open cycles -> top-20 24h movers."""
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    tag = uuid4().hex[:6].upper()
    now = datetime(2026, 12, 27, 10, 0, tzinfo=timezone.utc)
    sig_r1 = f"HR1{tag}-USDT-SWAP"
    sig_r3 = f"HR3{tag}-USDT-SWAP"
    sig_old = f"HOLD{tag}-USDT-SWAP"
    cyc_sym = f"HCYC{tag}-USDT-SWAP"
    mover_syms = [f"HMV{i:02d}{tag}-USDT-SWAP" for i in range(25)]
    all_syms = [sig_r1, sig_r3, sig_old, cyc_sym, *mover_syms]
    try:
        # 1) R1/R2/R3 within 72h (priority 1), plus an expired 80h trigger ignored
        await conn.execute(
            "INSERT INTO bn.shadow_signal_events "
            "(signal, signal_group, side, symbol, t) VALUES "
            "('A', 'short_keg', 1, $1, $4), "
            "('C', 'premium_flip', 1, $2, $5), "
            "('B', 'crowded', -1, $3, $6)",
            sig_r1,
            sig_r3,
            sig_old,
            now - timedelta(hours=2),
            now - timedelta(hours=1),
            now - timedelta(hours=80),
        )
        # 2) Open cycle (priority 2); also add sig_r1 to test cross-tier dedupe
        await conn.execute(
            "INSERT INTO bn.library_cycles "
            "(symbol, direction, kind, status, start_at, trigger_at, extreme_at, "
            "sources) VALUES "
            "($1, 'up', 'fast', 'open', $3, $3, $4, ARRAY['detector']::text[]), "
            "($2, 'up', 'fast', 'open', $3, $3, $4, ARRAY['detector']::text[])",
            cyc_sym,
            sig_r1,
            now - timedelta(hours=10),
            now - timedelta(hours=1),
        )
        # 3) 25 movers on bn.feature_hourly (only top 20 should enter priority 3)
        h_prev = now - timedelta(hours=24)
        h_cur = now - timedelta(hours=1)
        for idx, sym in enumerate(mover_syms):
            # idx=0 has largest 24h move (25%), idx=24 has smallest (1%)
            cur_close = 100.0 * (1.0 + (25 - idx) * 0.01)
            await conn.execute(
                "INSERT INTO bn.feature_hourly ("
                "symbol, hour, close, long_liq_usd, short_liq_usd, minutes, "
                "final_minutes, trade_minutes, oi_minutes, funding_minutes, "
                "basis_minutes, obi_minutes"
                ") VALUES "
                "($1, $2, 100.0, 0, 0, 60, 60, 60, 60, 60, 60, 60), "
                "($1, $3, $4, 0, 0, 60, 60, 60, 60, 60, 60, 60)",
                sym,
                h_prev,
                h_cur,
                cur_close,
            )

        rows = await conn.fetch(
            HOT_SYMBOLS_SQL,
            now - HOT_SIGNAL_LOOKBACK,
            now,
            HOT_MOVERS_LIMIT,
            HOT_LANE_LIMIT,
        )
        got = [r["symbol"] for r in rows if r["symbol"] in set(all_syms)]
        # Deduplicated: sig_r3 (more recent) & sig_r1 first, then open cyc, then top 20
        assert got[:3] == [sig_r3, sig_r1, cyc_sym]
        assert sig_old not in got
        assert len(got) == 3 + HOT_MOVERS_LIMIT
        assert got[3:] == mover_syms[:HOT_MOVERS_LIMIT]
        assert len(rows) <= HOT_LANE_LIMIT
    finally:
        await conn.execute(
            "DELETE FROM bn.shadow_signal_events WHERE symbol = ANY($1::text[])",
            all_syms,
        )
        await conn.execute(
            "DELETE FROM bn.library_cycles WHERE symbol = ANY($1::text[])",
            all_syms,
        )
        await conn.execute(
            "DELETE FROM bn.feature_hourly WHERE symbol = ANY($1::text[])",
            all_syms,
        )
        await conn.close()

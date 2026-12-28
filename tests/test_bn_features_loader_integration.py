"""DB integration tests for Step S5 Binance feature loader & upsert."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.binance.features import (
    compute_and_store_minute,
    get_top_account_live_start,
    load_minute,
    verify_bn_schema,
)
from backend.binance.features_main import (
    _CATCHUP_MINUTES_SQL,
    find_catchup_minutes,
    run_hourly,
)
from backend.binance.features_proof import audit_final_minutes

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _sym(tag: str) -> str:
    return f"BNL{tag.upper()}{uuid4().hex[:6].upper()}-USDT-SWAP"


async def test_loader_all_sources_edges_and_upsert_revision_idempotence():
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    # Use a UTC midnight >= 2026-12-22 so minute (00:05) and hourly (>=00:00)
    # are always after LIVE_MINUTE_START / LIVE_HOURLY_START.
    today = max(
        datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0),
        datetime(2026, 12, 22, 0, 0, tzinfo=timezone.utc),
    )
    minute = today + timedelta(minutes=5)
    end = minute + timedelta(minutes=1)

    s_full = _sym("FULL")
    s_miss = _sym("MISS")
    s_new = _sym("NEW")
    s_new_gap = _sym("GAP")
    s_co = _sym("CO")
    s_co_past = _sym("COP")
    all_syms = [s_full, s_miss, s_new, s_new_gap, s_co, s_co_past]

    try:
        async with pool.acquire() as conn:
            await conn.execute((SCRIPTS / "migrate_bn_features.sql").read_text())
            await verify_bn_schema(pool)

            # 1) Active symbols in public.bn_symbols
            for sym, tier, onboard, interval_h in (
                (s_full, "fast", today - timedelta(days=30), 8),
                (s_miss, "slow", today - timedelta(days=30), 4),
                (s_new, "fast", today + timedelta(minutes=2, seconds=30), 8),
                (s_new_gap, "fast", today + timedelta(minutes=2, seconds=30), 8),
                (s_co, "fast", today - timedelta(days=30), 8),
                (s_co_past, "fast", today - timedelta(days=30), 8),
            ):
                await conn.execute(
                    "INSERT INTO public.bn_symbols ("
                    "symbol, binance_symbol, display_name, status, exchange_status, "
                    "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                    "ratio_tier, tier_since, updated_at"
                    ") VALUES ($1,$2,$3,'active','TRADING',$4,$5,$5,$6,$7,$5,$5)",
                    sym,
                    sym.replace("-USDT-SWAP", "USDT"),
                    sym.split("-")[0],
                    onboard,
                    today - timedelta(days=1),
                    interval_h,
                    tier,
                )

            # Modes:
            # - s_full in 'reference' (must be treated as FULL on Binance!)
            # - s_co in 'candles_only'
            # - s_co_past was 'candles_only' earlier today [00:00, 00:03), full at 00:05
            await conn.execute(
                "INSERT INTO public.collection_modes "
                "(symbol, mode, valid_from, valid_to, note) VALUES "
                "($1, 'reference', $4, NULL, 'test-ref'), "
                "($2, 'candles_only', $4, NULL, 'test-co'), "
                "($3, 'candles_only', $5, $6, 'test-co-past')",
                s_full,
                s_co,
                s_co_past,
                today - timedelta(hours=1),
                today,
                today + timedelta(minutes=3),
            )

            # 2) Klines: s_full has UTC day [00:00..00:05] + prior 60m for volatility
            for offset in range(-59, 1):
                kt = minute + timedelta(minutes=offset)
                px = Decimal("100") + Decimal(str((offset % 5) * 0.1))
                await conn.execute(
                    "INSERT INTO public.bn_kline_1m ("
                    "time, symbol, open, high, low, close, volume, quote_volume, "
                    "trade_count, taker_buy_volume, taker_buy_quote_volume, source, "
                    "receipt_timestamp"
                    ") VALUES ($1,$2,$3,$4,$5,$6,10,1000,25,6,600,'ws',$7)",
                    kt,
                    s_full,
                    px,
                    px + Decimal("1"),
                    px - Decimal("1"),
                    px + Decimal("0.2"),
                    kt + timedelta(seconds=61),
                )
            # s_miss: minute only
            # s_new: 00:03..00:05 complete after ceil_minute(00:02:30) = 00:03
            # s_new_gap: missing 00:04 -> incomplete_cvd_day
            # s_co: minute only; s_co_past: full 00:00..00:05 (poisoned by past CO)
            for sym, times in (
                (s_miss, [minute]),
                (s_new, [today + timedelta(minutes=m) for m in (3, 4, 5)]),
                (s_new_gap, [today + timedelta(minutes=m) for m in (3, 5)]),
                (s_co, [minute]),
                (s_co_past, [today + timedelta(minutes=m) for m in range(6)]),
            ):
                for kt in times:
                    await conn.execute(
                        "INSERT INTO public.bn_kline_1m ("
                        "time, symbol, open, high, low, close, volume, quote_volume, "
                        "trade_count, taker_buy_volume, taker_buy_quote_volume, "
                        "source, receipt_timestamp"
                        ") VALUES ($1,$2,50,51,49,50,4,200,10,3,150,'ws',$3)",
                        kt,
                        sym,
                        kt + timedelta(seconds=61),
                    )

            # 3) Quiet-coin OI for s_full: event_time 10m old, receipt fresh -> VALID
            await conn.execute(
                "INSERT INTO public.bn_open_interest "
                "(time, symbol, open_interest, event_time, receipt_timestamp) VALUES "
                "($1, $2, 1000, $3, $4), ($5, $2, 950, $6, $7)",
                minute,
                s_full,
                minute - timedelta(minutes=10),
                minute + timedelta(seconds=25),
                minute - timedelta(minutes=1),
                minute - timedelta(minutes=11),
                minute - timedelta(seconds=35),
            )

            # 4) Mark + funding for s_full (this & last minute)
            await conn.execute(
                "INSERT INTO public.bn_mark_1m ("
                "time, symbol, mark_price, index_price, funding_rate_est, "
                "next_funding_time, event_time, receipt_timestamp"
                ") VALUES "
                "($1,$2,100.3,100.2,0.0002,$3,$4,$4), "
                "($5,$2,100.1,100.0,0.0001,$3,$6,$6)",
                minute,
                s_full,
                today + timedelta(hours=8),
                minute + timedelta(seconds=59),
                minute - timedelta(minutes=1),
                minute - timedelta(seconds=1),
            )

            # 5) Book for s_full (receipt slightly after end -> clamped to end)
            await conn.execute(
                "INSERT INTO public.bn_book_1m ("
                "time, symbol, event_time, receipt_timestamp, mid, "
                "bid_qty_px_10bps, ask_qty_px_10bps, bid_exhausted, ask_exhausted, "
                "depth_source, requested_levels, bids, asks"
                ") VALUES ($1,$2,$3,$4,100.2,40000,30000,false,false,"
                "'rest_depth',50,$5::jsonb,$6::jsonb)",
                minute,
                s_full,
                minute + timedelta(seconds=57),
                end + timedelta(milliseconds=200),
                json.dumps([["100.15", "10"], ["100.10", "20"]]),
                json.dumps([["100.25", "10"], ["100.30", "20"]]),
            )

            # 6) Liquidations for s_full: sell = long_liq, buy = short_liq
            await conn.execute(
                "INSERT INTO public.bn_liquidations "
                "(time, symbol, side, quantity, price, receipt_timestamp) VALUES "
                "($1,$2,'sell',5,100,$1), ($3,$2,'buy',2,100,$3)",
                minute + timedelta(seconds=10),
                s_full,
                minute + timedelta(seconds=20),
            )

            # 7) bn_ratios_5m:
            #    - s_full: on-time 00:00 (all 3 metrics) + LATE 00:05 (receipt > end!)
            #    - s_miss (slow tier): 1500s-old ratio (<= 1620s -> VALID, within 45m)
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1,$2,'global_account',1.15,0.535,0.465,$3), "
                "($4,$2,'global_account',9.99,0.909,0.091,$5), "
                "($1,$2,'top_position',1.35,0.574,0.426,$3), "
                "($1,$2,'top_account',1.55,0.608,0.392,$3), "
                "($4,$2,'top_account',8.88,0.899,0.101,$5), "
                "($6,$7,'global_account',1.50,0.600,0.400,$8)",
                today,
                s_full,
                today + timedelta(minutes=2),
                minute,
                end + timedelta(seconds=30),
                minute - timedelta(minutes=25),  # 1560s before end -> VALID for slow
                s_miss,
                minute - timedelta(minutes=24),
            )

        # Verify raw loader snapshot
        loaded = await load_minute(pool, minute, symbols=all_syms)
        assert set(loaded) == set(all_syms)
        assert loaded[s_full]["incomplete_cvd_day"] is False
        assert loaded[s_full]["oi_event_time"] == minute - timedelta(minutes=10)
        assert loaded[s_full]["book"]["book_timestamp"] == end
        assert loaded[s_new]["incomplete_cvd_day"] is False
        assert loaded[s_new_gap]["incomplete_cvd_day"] is True
        assert loaded[s_co]["candles_only"] is True
        assert loaded[s_co_past]["candles_only"] is False
        assert loaded[s_co_past]["incomplete_cvd_day"] is True

        # Provisional write (now = end + 12s): is_final=False, revision_count=0
        prov_rows, _ = await compute_and_store_minute(
            pool, minute, now=end + timedelta(seconds=12), symbols=all_syms
        )
        by_sym = {r["symbol"]: r for r in prov_rows}

        # s_full assertions (every source + reference treated as FULL)
        rf = by_sym[s_full]
        assert rf["is_final"] is False
        assert rf["trade_status"] == "VALID"
        assert rf["cvd_status"] is None
        assert rf["cvd"] == pytest.approx(6 * 200.0)
        assert rf["oi_status"] == "VALID"
        assert rf["oi_delta"] == pytest.approx(50.0)
        assert rf["funding_status"] == "VALID"
        assert rf["funding_trend"] == pytest.approx(0.0001)
        assert rf["basis_status"] == "VALID"
        assert rf["book_status"] == "VALID"
        assert rf["book_time"] == end
        assert rf["obi_10bps_status"] == "VALID"
        assert rf["long_liq_usd"] == pytest.approx(500.0)
        assert rf["short_liq_usd"] == pytest.approx(200.0)
        assert rf["liq_imbalance"] == pytest.approx((200.0 - 500.0) / 700.0)
        assert rf["account_ls_status"] == "VALID"
        assert rf["account_ls_ratio"] == pytest.approx(1.15)  # late 9.99 hidden!
        assert rf["top_account_ls_status"] == "VALID"
        assert rf["top_account_ls_ratio"] == pytest.approx(1.55)  # late 8.88 hidden!
        assert rf["top_account_ls_time"] == today
        assert rf["top_position_ls_ratio"] == pytest.approx(1.35)
        assert rf["funding_interval_hours"] == 8
        assert rf["data_source"] == "live"

        # s_miss assertions (missing sources + slow-tier 960s ratio VALID)
        rm = by_sym[s_miss]
        assert rm["oi_status"] == "MISSING"
        assert rm["funding_status"] == "MISSING"
        assert rm["book_status"] == "MISSING"
        assert rm["basis_status"] == "MISSING"
        assert rm["account_ls_status"] == "VALID"
        assert rm["account_ls_ratio"] == pytest.approx(1.50)
        expected_tacc = (
            "MISSING" if minute >= get_top_account_live_start() else "NOT_COLLECTED"
        )
        assert rm["top_account_ls_status"] == expected_tacc
        assert rm["funding_interval_hours"] == 4

        # s_new (listed today, complete) vs s_new_gap (listed today, missing 00:04)
        rn = by_sym[s_new]
        assert rn["cvd_status"] is None
        assert rn["cvd"] == pytest.approx(3 * 100.0)
        rg = by_sym[s_new_gap]
        assert rg["cvd_status"] == "INCOMPLETE_DAY"
        assert rg["cvd"] is None

        # s_co (candles_only) vs s_co_past (was candles_only earlier today)
        rc = by_sym[s_co]
        assert rc["trade_status"] == "NOT_COLLECTED"
        assert rc["oi_status"] == "NOT_COLLECTED"
        assert rc["book_status"] == "NOT_COLLECTED"
        assert rc["account_ls_status"] == "NOT_COLLECTED"
        assert rc["top_account_ls_status"] == "NOT_COLLECTED"
        assert rc["cvd_status"] == "NOT_COLLECTED"
        rcp = by_sym[s_co_past]
        assert rcp["trade_status"] == "VALID"
        assert rcp["cvd_status"] == "INCOMPLETE_DAY"
        assert rcp["cvd"] is None

        # Upsert revision_count idempotence:
        # provisional (0) -> final (1) -> identical final (1) -> changed final (2)
        rev0 = await pool.fetchval(
            "SELECT revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        assert rev0 == 0

        # Catch-up includes `minute` before finalization
        catchup_before = await find_catchup_minutes(pool, end + timedelta(minutes=10))
        assert minute in catchup_before

        await compute_and_store_minute(
            pool, minute, now=end + timedelta(minutes=7), symbols=all_syms
        )
        rev1 = await pool.fetchval(
            "SELECT revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        assert rev1 == 1
        catchup_after = await find_catchup_minutes(pool, end + timedelta(minutes=10))
        assert minute not in catchup_after

        await compute_and_store_minute(
            pool, minute, now=end + timedelta(minutes=8), symbols=all_syms
        )
        rev1_again = await pool.fetchval(
            "SELECT revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        assert rev1_again == 1

        # Mutate kline value -> changed final bumps revision_count to 2
        await pool.execute(
            "UPDATE public.bn_kline_1m SET close = close + 0.5 "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        await compute_and_store_minute(
            pool, minute, now=end + timedelta(minutes=9), symbols=[s_full]
        )
        rev2 = await pool.fetchval(
            "SELECT revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        assert rev2 == 2

        # A non-final write (now < end + 6m) must NEVER downgrade a final row
        await compute_and_store_minute(
            pool, minute, now=end + timedelta(seconds=12), symbols=[s_full]
        )
        still_final = await pool.fetchrow(
            "SELECT is_final, revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            minute,
            s_full,
        )
        assert still_final["is_final"] is True
        assert still_final["revision_count"] == 2

        # Delisted (status='inactive') coin stays auditable when symbols are passed
        await pool.execute(
            "UPDATE public.bn_symbols SET status = 'inactive' WHERE symbol = $1",
            s_full,
        )
        audit = await audit_final_minutes(pool, 5, seed=1)
        assert audit["minutes_checked"] >= 1
        assert audit["differences"] == {}
        await pool.execute(
            "UPDATE public.bn_symbols SET status = 'active' WHERE symbol = $1",
            s_full,
        )

        # Hourly writes ONLY into bn.feature_hourly and NEVER into public.feature_hourly
        await pool.execute(
            "INSERT INTO public.market_features_1m ("
            "time, symbol, price_open, price_high, price_low, price_close, "
            "volume_usd, trade_status, coverage, quality, age_seconds, "
            "source_flags, is_final"
            ") VALUES ($1,$2,999,999,999,999,999,'VALID',1,1,0,31,true)",
            minute,
            s_full,
        )
        hourly_res = await run_hourly(pool, today + timedelta(hours=1, minutes=12))
        assert hourly_res is not None
        bn_h = await pool.fetchrow(
            "SELECT close FROM bn.feature_hourly WHERE hour=$1 AND symbol=$2",
            today,
            s_full,
        )
        pub_h = await pool.fetchrow(
            "SELECT close FROM public.feature_hourly WHERE hour=$1 AND symbol=$2",
            today,
            s_full,
        )
        assert bn_h is not None
        assert bn_h["close"] == pytest.approx(100.7)  # bn (100.2+0.5), NOT public 999!
        assert pub_h is None
    finally:
        async with pool.acquire() as conn:
            for tbl in (
                "bn.feature_hourly",
                "bn.market_features_1m",
                "public.feature_hourly",
                "public.market_features_1m",
                "public.bn_kline_1m",
                "public.bn_open_interest",
                "public.bn_mark_1m",
                "public.bn_book_1m",
                "public.bn_liquidations",
                "public.bn_ratios_5m",
                "public.collection_modes",
                "public.bn_symbols",
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE symbol = ANY($1::text[])",
                    all_syms,
                )
        await pool.close()


async def test_find_catchup_minutes_prunes_old_archive_chunks_and_filters_final():
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    sym = _sym("CATCHUP")
    old_minute = datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc)
    m_missing = datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc)
    m_final = datetime(2026, 12, 22, 10, 1, tzinfo=timezone.utc)
    m_nonfinal = datetime(2026, 12, 22, 10, 2, tzinfo=timezone.utc)
    now = datetime(2026, 12, 22, 10, 15, 12, tzinfo=timezone.utc)
    start = datetime(2026, 12, 21, 10, 15, tzinfo=timezone.utc)
    cutoff = datetime(2026, 12, 22, 10, 8, tzinfo=timezone.utc)
    try:
        async with pool.acquire() as conn:
            await conn.execute((SCRIPTS / "migrate_bn_features.sql").read_text())

            # Seed an old archive chunk row far outside the 24h catch-up window
            await conn.execute(
                "INSERT INTO bn.market_features_1m ("
                "time, symbol, coverage, quality, age_seconds, source_flags, "
                "is_final, data_source"
                ") VALUES ($1::timestamptz, $2, 1.0, 1.0, 0, 31, TRUE, 'archive')",
                old_minute,
                sym,
            )
            # Seed 3 live minutes of klines: missing, final, and non-final
            for m in (m_missing, m_final, m_nonfinal):
                await conn.execute(
                    "INSERT INTO public.bn_kline_1m ("
                    "time, symbol, open, high, low, close, volume, quote_volume, "
                    "trade_count, taker_buy_volume, taker_buy_quote_volume, source, "
                    "receipt_timestamp"
                    ") VALUES ($1::timestamptz, $2, 100, 101, 99, 100, 10, 1000, "
                    "5, 5, 500, 'ws', $1::timestamptz + interval '61 seconds')",
                    m,
                    sym,
                )
            await conn.execute(
                "INSERT INTO bn.market_features_1m ("
                "time, symbol, coverage, quality, age_seconds, source_flags, "
                "is_final, data_source"
                ") VALUES "
                "($1::timestamptz, $3, 1.0, 1.0, 0, 31, TRUE, 'live'), "
                "($2::timestamptz, $3, 1.0, 1.0, 0, 31, FALSE, 'live')",
                m_final,
                m_nonfinal,
                sym,
            )

            old_chunk = await conn.fetchval(
                "SELECT chunk_name FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'bn' "
                "AND hypertable_name = 'market_features_1m' "
                "AND range_start <= $1::timestamptz "
                "AND range_end > $1::timestamptz LIMIT 1",
                old_minute,
            )
            assert old_chunk is not None
            plan_rows = await conn.fetch(
                f"EXPLAIN {_CATCHUP_MINUTES_SQL}", start, cutoff
            )
            plan = "\n".join(str(r[0]) for r in plan_rows)
            assert old_chunk not in plan, f"Archive chunk was scanned:\n{plan}"

        found = await find_catchup_minutes(pool, now)
        assert m_missing in found
        assert m_nonfinal in found
        assert m_final not in found
    finally:
        async with pool.acquire() as conn:
            for tbl in ("bn.market_features_1m", "public.bn_kline_1m"):
                await conn.execute(f"DELETE FROM {tbl} WHERE symbol = $1", sym)
        await pool.close()


async def test_1m_spot_live_pass1_pass2_multiplier_delisted_and_audit(monkeypatch):
    """Real DB: 1m spot VALID/1000X/NO_SPOT_PAIR/PENDING->VALID/MISSING & audit."""
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    # Anchor to a fixed minute >= 2026-12-28 12:00 UTC and inside 7d retention
    now_base = max(
        datetime.now(timezone.utc).replace(second=0, microsecond=0),
        datetime(2026, 12, 28, 12, 10, tzinfo=timezone.utc),
    )
    live_start = now_base - timedelta(minutes=2)
    m_pre = now_base - timedelta(minutes=3)
    m_live = now_base - timedelta(minutes=1)
    monkeypatch.setenv("BINANCE_SPOT_FEATURES_1M_LIVE_START", live_start.isoformat())

    s_mult = _sym("SP1000")
    s_late = _sym("SPLATE")
    s_miss = _sym("SPMISS")
    s_del = _sym("SPDEL")
    s_none = _sym("SPNONE")
    syms = [s_mult, s_late, s_miss, s_del, s_none]

    try:
        async with pool.acquire() as conn:
            for sym in syms:
                await conn.execute(
                    "INSERT INTO public.bn_symbols ("
                    "symbol, binance_symbol, display_name, status, exchange_status, "
                    "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                    "ratio_tier, tier_since, updated_at"
                    ") VALUES ($1,$2,$3,'active','TRADING',$4,$4,$4,8,'fast',$4,$4)",
                    sym,
                    sym.replace("-USDT-SWAP", "USDT"),
                    sym,
                    m_live - timedelta(days=30),
                )
                for m in (m_pre, m_live):
                    await conn.execute(
                        "INSERT INTO public.bn_kline_1m ("
                        "time, symbol, open, high, low, close, volume, quote_volume, "
                        "trade_count, taker_buy_volume, taker_buy_quote_volume, "
                        "source, receipt_timestamp"
                        ") VALUES ($1,$2,100,103,99,102,10,1000,20,6,600,'ws',$3)",
                        m,
                        sym,
                        m + timedelta(seconds=61),
                    )
            # Spot pairs: 1000X VALID, late VALID, missing VALID, delisted past
            await conn.execute(
                "INSERT INTO public.bn_spot_pairs ("
                "perp_symbol, spot_symbol, multiplier, source, status, "
                "first_kline_at, delisted_at, validated_at, updated_at"
                ") VALUES "
                "($1, $2, 1000, 'constituents', 'VALID', $9, NULL, $10, $10), "
                "($3, $4, 1, 'exact', 'VALID', $9, NULL, $10, $10), "
                "($5, $6, 1, 'exact', 'VALID', $9, NULL, $10, $10), "
                "($7, $8, 1, 'exact', 'DELISTED', $9, $11, $10, $10)",
                s_mult,
                f"P{s_mult[:8]}USDT",
                s_late,
                f"L{s_late[:8]}USDT",
                s_miss,
                f"M{s_miss[:8]}USDT",
                s_del,
                f"D{s_del[:8]}USDT",
                m_live - timedelta(days=10),
                m_live,
                m_live - timedelta(minutes=5),
            )
            # Initial spot kline for s_mult only (close=0.100, mult=1000 -> +2% prem)
            for m in (m_pre, m_live):
                await conn.execute(
                    "INSERT INTO public.bn_spot_kline_1m ("
                    "time, symbol, spot_symbol, open, high, low, close, "
                    "quote_volume, trades, taker_buy_quote_volume, received_at"
                    ") VALUES ($1,$2,$3,0.100,0.101,0.099,0.100,3000,50,2000,$4)",
                    m,
                    s_mult,
                    f"P{s_mult[:8]}USDT",
                    m + timedelta(seconds=62),
                )

        # Pre-S3 minute -> spot_status stays NULL even for s_mult
        await compute_and_store_minute(pool, m_pre, final=True, symbols=syms)
        # Pass 1 (non-final) on m_live -> s_mult VALID, s_late/s_miss PENDING,
        # s_del/s_none NO_SPOT_PAIR
        await compute_and_store_minute(pool, m_live, final=False, symbols=syms)

        async with pool.acquire() as conn:
            pre_row = await conn.fetchrow(
                "SELECT spot_status, spot_volume_usd FROM bn.market_features_1m "
                "WHERE symbol = $1 AND time = $2",
                s_mult,
                m_pre,
            )
            assert pre_row["spot_status"] is None
            assert pre_row["spot_volume_usd"] is None

            p1 = {
                r["symbol"]: dict(r)
                for r in await conn.fetch(
                    "SELECT symbol, spot_status, spot_volume_usd, spot_delta_usd, "
                    "spot_trades, spot_share, spot_premium, is_final "
                    "FROM bn.market_features_1m WHERE symbol = ANY($1::text[]) "
                    "AND time = $2",
                    syms,
                    m_live,
                )
            }
        assert p1[s_mult]["spot_status"] == "VALID"
        assert p1[s_mult]["spot_volume_usd"] == pytest.approx(3000.0)
        assert p1[s_mult]["spot_delta_usd"] == pytest.approx(1000.0)
        assert p1[s_mult]["spot_trades"] == 50
        assert p1[s_mult]["spot_share"] == pytest.approx(0.75)
        assert p1[s_mult]["spot_premium"] == pytest.approx(0.02)
        assert p1[s_late]["spot_status"] == "PENDING"
        assert p1[s_miss]["spot_status"] == "PENDING"
        assert p1[s_del]["spot_status"] == "NO_SPOT_PAIR"
        assert p1[s_del]["spot_volume_usd"] is None
        assert p1[s_none]["spot_status"] == "NO_SPOT_PAIR"
        assert p1[s_none]["spot_volume_usd"] is None

        # Late spot kline arrives for s_late before pass 2 (finalization)
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO public.bn_spot_kline_1m ("
                "time, symbol, spot_symbol, open, high, low, close, "
                "quote_volume, trades, taker_buy_quote_volume, received_at"
                ") VALUES ($1,$2,$3,100,102,99,100,1000,12,400,$4)",
                m_live,
                s_late,
                f"L{s_late[:8]}USDT",
                m_live + timedelta(seconds=120),
            )
        await compute_and_store_minute(pool, m_live, final=True, symbols=syms)

        async with pool.acquire() as conn:
            p2 = {
                r["symbol"]: dict(r)
                for r in await conn.fetch(
                    "SELECT symbol, spot_status, spot_volume_usd, spot_delta_usd, "
                    "spot_share, spot_premium, is_final, revision_count "
                    "FROM bn.market_features_1m WHERE symbol = ANY($1::text[]) "
                    "AND time = $2",
                    syms,
                    m_live,
                )
            }
        assert p2[s_late]["spot_status"] == "VALID"
        assert p2[s_late]["spot_volume_usd"] == pytest.approx(1000.0)
        assert p2[s_late]["spot_delta_usd"] == pytest.approx(-200.0)
        assert p2[s_late]["spot_share"] == pytest.approx(0.5)
        assert p2[s_late]["spot_premium"] == pytest.approx(0.02)
        assert p2[s_late]["is_final"] is True
        assert p2[s_miss]["spot_status"] == "MISSING"
        assert p2[s_miss]["spot_volume_usd"] is None
        assert p2[s_miss]["is_final"] is True
    finally:
        async with pool.acquire() as conn:
            for tbl, col in (
                ("bn.market_features_1m", "symbol"),
                ("public.bn_spot_kline_1m", "symbol"),
                ("public.bn_spot_pairs", "perp_symbol"),
                ("public.bn_kline_1m", "symbol"),
                ("public.bn_symbols", "symbol"),
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE {col} = ANY($1::text[])", syms
                )
        await pool.close()

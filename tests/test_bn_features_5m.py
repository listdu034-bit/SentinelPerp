"""Unit & TimescaleDB integration tests for bn.market_features_5m (doc 87 step 3)."""

from __future__ import annotations

import asyncio
import io
import os
import subprocess
import sys
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import asyncpg
import pytest

from backend.binance import features_5m as f5m_mod
from backend.binance import features_5m_backfill as f5m_bf_mod
from backend.binance import features_main as main_mod
from backend.binance.features_5m import (
    ARCHIVE_RATIO_DELAY,
    BN_5M_BACKFILL_LOCK,
    BN_5M_LOCK,
    FIVE_MINUTES,
    affected_5m_buckets,
    floor_5m,
    next_5m_pass_schedule,
    reroll_5m_buckets,
    run_5m_pass1,
    run_5m_pass2,
)
from backend.binance.features_5m_backfill import (
    PROGRESS_STATE_KEY,
    backfill_5m_day,
    backfill_5m_range,
    compare_live_vs_archive_ratios,
    extract_archive_ratio_tuples,
    iter_day_slices,
)
from backend.binance.features_main import BinanceFeaturesRunner
from backend.binance.history_sources import ArchiveDownloader, archive_url

UTC = timezone.utc
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
REQUIRES_DB = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


def _zip_bytes(name: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, text.encode("utf-8"))
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Pure unit tests
# ---------------------------------------------------------------------------


def test_no_binance_image_only_imports_in_features_5m():
    forbidden = (
        "backend.binance.main",
        "backend.binance.refill",
        "backend.binance.ingest",
        "backend.binance.rest",
        "backend.binance.feeds",
    )
    code = (
        "import sys, backend.binance.features_5m, backend.binance.features_5m_backfill;"
        f" bad = [m for m in {forbidden!r} if m in sys.modules];"
        " assert not bad, bad"
    )
    res = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr


def test_floor_5m_and_next_5m_pass_schedule():
    assert BN_5M_LOCK == 420303
    assert floor_5m(datetime(2026, 12, 27, 12, 7, 45, tzinfo=UTC)) == datetime(
        2026, 12, 27, 12, 5, 0, tzinfo=UTC
    )
    # 12:00:00 -> Pass 1 at 12:02:30 (150s)
    delay, name = next_5m_pass_schedule(datetime(2026, 12, 27, 12, 0, 0, tzinfo=UTC))
    assert name == "pass1" and delay == pytest.approx(150.0)
    # 12:02:30 -> Pass 2 at 12:04:50 (140s)
    delay, name = next_5m_pass_schedule(datetime(2026, 12, 27, 12, 2, 30, tzinfo=UTC))
    assert name == "pass2" and delay == pytest.approx(140.0)
    # 12:04:49.5 (< 1s before pass2) -> advances to next Pass 1 at 12:07:30 (160.5s)
    delay, name = next_5m_pass_schedule(
        datetime(2026, 12, 27, 12, 4, 49, 500_000, tzinfo=UTC)
    )
    assert name == "pass1" and delay == pytest.approx(160.5)


def test_affected_5m_buckets_groups_and_sorts():
    b0 = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 27, 12, 5, tzinfo=UTC)
    plan = [
        (b0 + timedelta(minutes=1), ("ETH-USDT-SWAP", "BTC-USDT-SWAP")),
        (b0 + timedelta(minutes=4), ("SOL-USDT-SWAP", "BTC-USDT-SWAP")),
        (b1 + timedelta(minutes=2), ("ETH-USDT-SWAP",)),
    ]
    assert affected_5m_buckets(plan) == {
        b0: ("BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"),
        b1: ("ETH-USDT-SWAP",),
    }


def test_extract_archive_ratio_tuples_and_overlap_comparison():
    day_start = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)
    day_end = day_start + timedelta(days=1)
    ct = datetime(2026, 12, 25, 0, 5, tzinfo=UTC)  # END of [00:00, 00:05)
    rows = [
        {
            "create_time": ct,
            "count_long_short_ratio": Decimal("1.2345"),
            "sum_toptrader_long_short_ratio": Decimal("1.5000"),
            "count_toptrader_long_short_ratio": Decimal("1.1111"),
        },
        # Out-of-day row (00:00 is END of previous day's 23:55 bucket) -> excluded
        {
            "create_time": day_start,
            "count_long_short_ratio": Decimal("9.9"),
            "sum_toptrader_long_short_ratio": Decimal("9.9"),
            "count_toptrader_long_short_ratio": Decimal("9.9"),
        },
    ]
    tuples = extract_archive_ratio_tuples(
        "BTC-USDT-SWAP", rows, day_start=day_start, day_end=day_end
    )
    assert tuples == [
        (
            "BTC-USDT-SWAP",
            day_start,
            "global_account",
            1.2345,
            ct + ARCHIVE_RATIO_DELAY,
        ),
        ("BTC-USDT-SWAP", day_start, "top_position", 1.5, ct + ARCHIVE_RATIO_DELAY),
        ("BTC-USDT-SWAP", day_start, "top_account", 1.1111, ct + ARCHIVE_RATIO_DELAY),
    ]

    live_match = [
        {
            "symbol": "BTC-USDT-SWAP",
            "time": ct,
            "metric": "global_account",
            "ratio": 1.2345,
        },
        {
            "symbol": "BTC-USDT-SWAP",
            "time": ct,
            "metric": "top_position",
            "ratio": 1.50001,
        },
        {
            "symbol": "BTC-USDT-SWAP",
            "time": ct,
            "metric": "top_account",
            "ratio": 1.1111,
        },
    ]
    ok = compare_live_vs_archive_ratios(live_match, tuples, tol=1e-4)
    assert ok["matched"] == 3
    assert ok["within_tol"] == 3
    assert ok["mismatches_count"] == 0

    live_bad = [
        {
            "symbol": "BTC-USDT-SWAP",
            "time": ct,
            "metric": "top_account",
            "ratio": 1.9999,
        },
    ]
    bad = compare_live_vs_archive_ratios(live_bad, tuples, tol=1e-4)
    assert bad["matched"] == 1
    assert bad["mismatches_count"] == 1
    assert bad["mismatches"][0]["metric"] == "top_account"


async def test_runner_late_kline_rerolls_5m_and_5m_loop_staggered(monkeypatch):
    rerolled: list[tuple[dict[datetime, tuple[str, ...]], datetime]] = []
    pass_calls: list[tuple[str, datetime]] = []

    class _FakeRedis:
        def connection(self):
            class _C:
                async def set(self, *args: Any, **kwargs: Any):
                    return True

            return _C()

    async def fake_compute(pool, minute, *, now, symbols=None):
        return [], {}

    async def fake_catchup(pool, now_dt):
        return []

    async def fake_scan(self, now_utc, max_minute):
        return None

    async def fake_save_wm(pool, wm, now):
        return None

    async def fake_reroll(pool, buckets, now):
        rerolled.append((dict(buckets), now))
        return {"buckets": len(buckets)}

    monkeypatch.setattr(main_mod, "compute_and_store_minute", fake_compute)
    monkeypatch.setattr(main_mod, "find_catchup_minutes", fake_catchup)
    monkeypatch.setattr(BinanceFeaturesRunner, "_scan_late_klines", fake_scan)
    monkeypatch.setattr(main_mod, "_save_watermark", fake_save_wm)

    now_dt = datetime(2026, 12, 27, 12, 10, 12, tzinfo=UTC)
    runner = BinanceFeaturesRunner(
        None,
        _FakeRedis(),
        wall_clock=lambda: now_dt,
        reroll_5m_fn=fake_reroll,
    )
    m_late = datetime(2026, 12, 27, 12, 1, tzinfo=UTC)
    runner._pending_late = [
        (m_late, ("BTC-USDT-SWAP",)),
        (m_late + timedelta(minutes=2), ("ETH-USDT-SWAP",)),
    ]
    await runner.tick_once(now=now_dt)
    assert len(rerolled) == 1
    assert rerolled[0][0] == {
        datetime(2026, 12, 27, 12, 0, tzinfo=UTC): ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
    }

    # Verify _loop_5m fires pass1 (:02:30) then pass2 (:04:50) and exits cleanly
    stop = asyncio.Event()
    times = iter(
        [
            datetime(2026, 12, 27, 12, 0, 0, tzinfo=UTC),
            datetime(2026, 12, 27, 12, 2, 30, tzinfo=UTC),
            datetime(2026, 12, 27, 12, 2, 30, tzinfo=UTC),
            datetime(2026, 12, 27, 12, 4, 50, tzinfo=UTC),
        ]
    )
    cur_t = [datetime(2026, 12, 27, 12, 0, 0, tzinfo=UTC)]

    def wall() -> datetime:
        try:
            cur_t[0] = next(times)
        except StopIteration:
            pass
        return cur_t[0]

    sleeps: list[float] = []

    async def fake_sleep_5m(sec: float) -> None:
        sleeps.append(sec)

    async def fake_p1(pool, now):
        pass_calls.append(("pass1", now))
        return {"rows_inserted": 1}

    async def fake_p2(pool, now):
        pass_calls.append(("pass2", now))
        stop.set()
        return {"rows_updated": 1}

    runner2 = BinanceFeaturesRunner(
        None,
        _FakeRedis(),
        wall_clock=wall,
        sleep_5m=fake_sleep_5m,
        pass1_5m_fn=fake_p1,
        pass2_5m_fn=fake_p2,
    )
    await runner2._loop_5m(stop)
    assert [c[0] for c in pass_calls] == ["pass1", "pass2"]
    assert sleeps == pytest.approx([150.0, 140.0])


# ---------------------------------------------------------------------------
# Real TimescaleDB integration tests
# ---------------------------------------------------------------------------


@REQUIRES_DB
async def test_bn_features_5m_migration_hypertable_compression_and_no_retention():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    mig = (SCRIPTS / "migrate_bn_features_5m.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_features_5m.sql").read_text()
    mig_v2 = (SCRIPTS / "migrate_bn_features_5m_v2.sql").read_text()
    rb_v2 = (SCRIPTS / "rollback_bn_features_5m_v2.sql").read_text()
    mig_spot = (SCRIPTS / "migrate_bn_spot_features.sql").read_text()
    rb_spot = (SCRIPTS / "rollback_bn_spot_features.sql").read_text()
    spot_cols = (
        "spot_status",
        "spot_volume_usd",
        "spot_taker_buy_usd",
        "spot_delta_usd",
        "spot_trades",
        "spot_share",
        "spot_premium",
    )
    v2_cols = (
        "bid_depth_10_avg",
        "ask_depth_10_avg",
        "obi_avg",
        "obi_last",
        "spread_bps_max",
        "bid_depth_10bps_usd_min",
        "ask_depth_10bps_usd_min",
        "basis_mark_index_bps_min",
        "basis_mark_index_bps_max",
        "obi_10bps_status",
        "high_minute",
        "low_minute",
        "bid_qty_px_5bps",
        "ask_qty_px_5bps",
        "bid_qty_px_25bps",
        "ask_qty_px_25bps",
        "bid_covered_bps",
        "ask_covered_bps",
        "bid_exhausted_minutes",
        "ask_exhausted_minutes",
        "liq_max_single_usd",
        "long_liq_count",
        "short_liq_count",
        "taker_buy_volume",
        "next_funding_time",
    )
    try:
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent
        await conn.execute(mig_v2)
        await conn.execute(mig_v2)  # idempotent
        await conn.execute(mig_spot)
        await conn.execute(mig_spot)  # idempotent

        cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'market_features_5m'"
            )
        }
        assert "oi_5m_change" not in cols
        for required in (
            "symbol",
            "time",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "volume_usd",
            "buy_volume_usd",
            "sell_volume_usd",
            "delta_usd",
            "trade_count",
            "avg_trade_size_usd",
            "cvd_last",
            "cvd_status",
            "oi",
            "oi_usd",
            "funding_rate",
            "funding_interval_hours",
            "basis_mark_index_bps_avg",
            "basis_mark_index_bps_last",
            "mark_close",
            "index_close",
            "account_ls_ratio",
            "account_ls_time",
            "account_ls_source",
            "account_ls_known_at",
            "top_position_ls_ratio",
            "top_position_ls_time",
            "top_position_ls_source",
            "top_position_ls_known_at",
            "top_account_ls_ratio",
            "top_account_ls_time",
            "top_account_ls_source",
            "top_account_ls_known_at",
            "long_liq_usd",
            "short_liq_usd",
            "liq_count",
            "obi_10bps_avg",
            "obi_10bps_last",
            "bid_depth_10bps_usd_avg",
            "ask_depth_10bps_usd_avg",
            "spread_bps_avg",
            "minutes_final",
            "ratios_complete",
            "revision_count",
            *v2_cols,
            *spot_cols,
        ):
            assert required in cols

        # Regular hypertable (7d chunks), NOT a continuous aggregate
        cagg = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.continuous_aggregates "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_5m'"
        )
        assert cagg == 0
        chunk_interval = await conn.fetchval(
            "SELECT time_interval FROM timescaledb_information.dimensions "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_5m'"
        )
        assert chunk_interval == timedelta(days=7)

        # Compression after 7d (segmentby=symbol, orderby=time DESC), NO retention
        comp = await conn.fetchval(
            "SELECT (config->>'compress_after')::interval "
            "FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_5m' "
            "AND proc_name = 'policy_compression'"
        )
        assert comp == timedelta(days=7)
        ret = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_5m' "
            "AND proc_name = 'policy_retention'"
        )
        assert ret == 0
        segmentby = [
            r["attname"]
            for r in await conn.fetch(
                "SELECT attname FROM timescaledb_information.compression_settings "
                "WHERE hypertable_schema = 'bn' "
                "AND hypertable_name = 'market_features_5m' "
                "AND segmentby_column_index IS NOT NULL "
                "ORDER BY segmentby_column_index"
            )
        ]
        assert segmentby == ["symbol"]

        # Safe v2 rollback removes only v2 columns; remigrate restores them
        await conn.execute(rb_v2)
        cols_after_v2_rb = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'market_features_5m'"
            )
        }
        for col in v2_cols:
            assert col not in cols_after_v2_rb
        assert "open" in cols_after_v2_rb

        # Safe spot rollback removes only spot columns on 1m & 5m; remigrate restores
        await conn.execute(rb_spot)
        cols_after_spot_rb = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'market_features_5m'"
            )
        }
        for col in spot_cols:
            assert col not in cols_after_spot_rb
        assert "open" in cols_after_spot_rb

        # Safe full rollback + clean remigrate (v1 + v2 + spot)
        await conn.execute(rb)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_5m')") is None
        )
        await conn.execute(mig)
        await conn.execute(mig_v2)
        await conn.execute(mig_spot)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_5m')")
            is not None
        )
    finally:
        await conn.execute(mig)
        await conn.execute(mig_v2)
        await conn.execute(mig_spot)
        await conn.close()


async def _seed_1m_bucket(
    conn: Any,
    symbol: str,
    bucket: datetime,
    *,
    is_final: bool = True,
    candles_only_mode: bool = False,
) -> None:
    for i in range(5):
        t = bucket + timedelta(minutes=i)
        o = 100.0 + i
        h = 105.0 + i
        low = 98.0 - i * 0.5
        c = 101.0 + i
        if candles_only_mode:
            await conn.execute(
                """
                INSERT INTO bn.market_features_1m (
                    time, symbol,
                    price_open, price_high, price_low, price_close, volume,
                    trade_status, cvd_status, oi_status, funding_status,
                    basis_status, book_status, obi_10bps_status, liq_status,
                    account_ls_status, top_position_ls_status, top_account_ls_status,
                    coverage, quality, age_seconds, source_flags, is_final
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, 10.0,
                    'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                    'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                    'NOT_COLLECTED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                    1.0, 1.0, 0, 0, $7
                )
                """,
                t,
                symbol,
                o,
                h,
                low,
                c,
                is_final,
            )
        else:
            await conn.execute(
                """
                INSERT INTO bn.market_features_1m (
                    time, symbol,
                    price_open, price_high, price_low, price_close, volume,
                    volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                    trade_count, cvd, cvd_status, trade_status,
                    oi, oi_usd, oi_status,
                    funding_rate, funding_interval_hours, funding_status,
                    basis_mark_index_bps, mark_close, index_close, basis_status,
                    long_liq_usd, short_liq_usd, liq_count, liq_status,
                    obi_10bps, obi_10bps_status,
                    bid_depth_10bps_usd, ask_depth_10bps_usd, spread_bps, book_status,
                    account_ls_status, top_position_ls_status, top_account_ls_status,
                    coverage, quality, age_seconds, source_flags, is_final
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7,
                    $8, $9, $10, $11,
                    $12, $13, NULL, 'VALID',
                    $14, $15, 'VALID',
                    $16, 8, 'VALID',
                    $17, $18, $19, 'VALID',
                    $20, $21, $22, 'OBSERVED',
                    $23, 'VALID',
                    $24, $25, $26, 'VALID',
                    'VALID', 'VALID', 'VALID',
                    1.0, 1.0, 0, 31, $27
                )
                """,
                t,
                symbol,
                o,
                h,
                low,
                c,
                10.0,  # volume (coin) -> sum 50
                1000.0,  # volume_usd -> sum 5000
                600.0,  # buy -> sum 3000
                400.0,  # sell -> sum 2000
                200.0,  # delta -> sum 1000
                10,  # trade_count -> sum 50 -> avg_trade_size = 100.0
                500.0 + i * 100.0,  # cvd_last = 900.0
                1000.0 + i * 10.0,  # oi last = 1040.0
                (1000.0 + i * 10.0) * c,  # oi_usd last = 1040 * 105 = 109200
                0.0001 * (i + 1),  # funding_rate last = 0.0005
                2.0 * (i + 1),  # basis avg = 6.0, last = 10.0
                c + 0.1,  # mark_close last = 105.1
                c,  # index_close last = 105.0
                50.0,  # long_liq_usd -> sum 250
                30.0,  # short_liq_usd -> sum 150
                1,  # liq_count -> sum 5
                0.1 * (i + 1),  # obi avg = 0.3, last = 0.5
                20000.0 + i * 1000.0,  # bid avg = 22000
                18000.0 + i * 1000.0,  # ask avg = 20000
                1.0 + i * 0.5,  # spread avg = 2.0
                is_final,
            )


@REQUIRES_DB
async def test_5m_aggregation_ratio_end_alignment_no_ffill_two_pass_and_late_reroll():
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    tag = uuid4().hex[:6].upper()
    sym = f"F5M{tag}-USDT-SWAP"
    co_sym = f"F5C{tag}-USDT-SWAP"
    syms = [sym, co_sym]
    # Use a timestamp within the last 24h so retention policies never drop it
    now_base = floor_5m(datetime.now(UTC) - timedelta(hours=2))
    bucket = now_base  # [bucket, bucket + 5m)
    ratio_start = bucket  # MUST NOT be joined to `bucket`!
    ratio_end = bucket + FIVE_MINUTES  # bucket END -> MUST be joined to `bucket`!

    try:
        async with pool.acquire() as conn:
            await _seed_1m_bucket(conn, sym, bucket, is_final=True)
            await _seed_1m_bucket(
                conn, co_sym, bucket, is_final=True, candles_only_mode=True
            )
            # Provisional 1m row in next bucket (is_final=False) must NOT be aggregated
            await _seed_1m_bucket(conn, sym, bucket + FIVE_MINUTES, is_final=False)
            # Seed a ratio at bucket START (`bucket`) to prove NO forward-fill!
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1, $2, 'global_account', 9.99, 0.9, 0.1, $3)",
                ratio_start,
                sym,
                ratio_start + timedelta(minutes=3),
            )

        # 1) Pass 1 at bucket + 7m30s: aggregates bucket [12:00..12:04], NO ffill!
        p1_now = bucket + timedelta(minutes=7, seconds=30)
        res1 = await run_5m_pass1(pool, p1_now)
        assert res1 is not None and res1["rows_inserted"] >= 2

        async with pool.acquire() as conn:
            r = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym,
                bucket,
            )
            r_next = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym,
                bucket + FIVE_MINUTES,
            )
            r_co = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                co_sym,
                bucket,
            )

        assert r is not None
        assert r_next is None  # provisional 1m rows excluded
        assert r["open"] == pytest.approx(100.0)
        assert r["high"] == pytest.approx(109.0)
        assert r["low"] == pytest.approx(96.0)
        assert r["close"] == pytest.approx(105.0)
        assert r["volume"] == pytest.approx(50.0)
        assert r["volume_usd"] == pytest.approx(5000.0)
        assert r["buy_volume_usd"] == pytest.approx(3000.0)
        assert r["sell_volume_usd"] == pytest.approx(2000.0)
        assert r["delta_usd"] == pytest.approx(1000.0)
        assert r["trade_count"] == 50
        assert r["avg_trade_size_usd"] == pytest.approx(100.0)
        assert r["cvd_last"] == pytest.approx(900.0)
        assert r["cvd_status"] is None
        assert r["oi"] == pytest.approx(1040.0)
        assert r["oi_usd"] == pytest.approx(1040.0 * 105.0)
        assert r["funding_rate"] == pytest.approx(0.0005)
        assert r["funding_interval_hours"] == 8
        assert r["basis_mark_index_bps_avg"] == pytest.approx(6.0)
        assert r["basis_mark_index_bps_last"] == pytest.approx(10.0)
        assert r["mark_close"] == pytest.approx(105.1)
        assert r["index_close"] == pytest.approx(105.0)
        assert r["long_liq_usd"] == pytest.approx(250.0)
        assert r["short_liq_usd"] == pytest.approx(150.0)
        assert r["liq_count"] == 5
        assert r["liq_status"] == "OBSERVED"
        assert r["obi_10bps_avg"] == pytest.approx(0.3)
        assert r["obi_10bps_last"] == pytest.approx(0.5)
        assert r["bid_depth_10bps_usd_avg"] == pytest.approx(22000.0)
        assert r["ask_depth_10bps_usd_avg"] == pytest.approx(20000.0)
        assert r["spread_bps_avg"] == pytest.approx(2.0)
        assert r["minutes_final"] == 5
        assert r["revision_count"] == 0
        # NO forward-fill from bucket START (9.99 ignored); all 3 PENDING
        assert r["account_ls_ratio"] is None
        assert r["account_ls_status"] == "PENDING"
        assert r["top_position_ls_status"] == "PENDING"
        assert r["top_account_ls_status"] == "PENDING"
        assert r["ratios_complete"] is False

        # candles_only coin is NOT_COLLECTED and immediately ratios_complete=True
        assert r_co is not None
        assert r_co["account_ls_status"] == "NOT_COLLECTED"
        assert r_co["top_position_ls_status"] == "NOT_COLLECTED"
        assert r_co["top_account_ls_status"] == "NOT_COLLECTED"
        assert r_co["ratios_complete"] is True

        # 2) Ratios arrive at bucket END (`bucket + 5m`) -> Pass 2 patches them
        known_live = ratio_end + timedelta(minutes=3, seconds=10)
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1, $2, 'global_account', 1.25, 0.556, 0.444, $3), "
                "($1, $2, 'top_position', 1.45, 0.592, 0.408, $3)",
                ratio_end,
                sym,
                known_live,
            )
        p2_res = await run_5m_pass2(pool, bucket + timedelta(minutes=9, seconds=50))
        assert p2_res is not None and p2_res["rows_updated"] >= 1

        async with pool.acquire() as conn:
            r2 = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym,
                bucket,
            )
        assert r2["account_ls_ratio"] == pytest.approx(1.25)
        assert r2["account_ls_status"] == "VALID"
        assert r2["account_ls_time"] == ratio_end
        assert r2["account_ls_source"] == "live"
        assert r2["account_ls_known_at"] == known_live
        assert r2["top_position_ls_ratio"] == pytest.approx(1.45)
        assert r2["top_position_ls_status"] == "VALID"
        assert r2["top_account_ls_status"] == "PENDING"
        assert r2["ratios_complete"] is False
        assert r2["revision_count"] == 1

        # 3) After 35m timeout (bucket + 41m), Pass 2 marks top_account MISSING
        p2_timeout = await run_5m_pass2(pool, bucket + timedelta(minutes=41))
        assert p2_timeout is not None and p2_timeout["rows_marked_missing"] >= 1
        async with pool.acquire() as conn:
            r3 = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym,
                bucket,
            )
        assert r3["top_account_ls_status"] == "MISSING"
        assert r3["ratios_complete"] is True
        assert r3["revision_count"] == 2

        # 4) Late 1m revision re-roll updates OHLCV, preserves VALID ratios, bumps rev
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE bn.market_features_1m "
                "SET price_close = 111.0, volume_usd = 2500.0 "
                "WHERE symbol = $1 AND time = $2",
                sym,
                bucket + timedelta(minutes=4),
            )
        rr = await reroll_5m_buckets(
            pool, {bucket: [sym]}, now=bucket + timedelta(minutes=42)
        )
        assert rr is not None and rr["rows_updated"] == 1
        async with pool.acquire() as conn:
            r4 = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym,
                bucket,
            )
        assert r4["close"] == pytest.approx(111.0)
        assert r4["volume_usd"] == pytest.approx(6500.0)
        assert r4["account_ls_ratio"] == pytest.approx(1.25)
        assert r4["account_ls_source"] == "live"
        assert r4["revision_count"] == 3

        # Re-rolling unchanged data is a no-op (revision_count stays 3)
        rr_noop = await reroll_5m_buckets(
            pool, {bucket: [sym]}, now=bucket + timedelta(minutes=43)
        )
        assert rr_noop is not None and rr_noop["rows_updated"] == 0
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])", syms
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])", syms
            )
            await conn.execute(
                "DELETE FROM public.bn_ratios_5m WHERE symbol = ANY($1::text[])", syms
            )
        await pool.close()


@REQUIRES_DB
async def test_5m_backfill_day_archive_overlap_and_idempotence(tmp_path):
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    tag = uuid4().hex[:6].upper()
    sym = f"BF5{tag}-USDT-SWAP"
    bn_sym = f"BF5{tag}USDT"
    # Yesterday UTC so the day is complete and inside 7-day retention window
    now_utc = datetime.now(UTC)
    target_day = (now_utc - timedelta(days=1)).date()
    day_start = datetime(target_day.year, target_day.month, target_day.day, tzinfo=UTC)
    bucket = day_start + timedelta(hours=1)  # 01:00..01:04
    ratio_end = bucket + FIVE_MINUTES  # 01:05
    live_receipt = ratio_end + timedelta(minutes=2)

    m_csv = (
        "create_time,symbol,sum_open_interest,sum_open_interest_value,"
        "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
        "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
        f"{ratio_end.strftime('%Y-%m-%d %H:%M:%S')},{bn_sym},5000,500000,"
        "1.3333,1.4500,1.2500,1.0\n"
    )
    zbytes = _zip_bytes("m.csv", m_csv)
    target_url = archive_url("metrics", bn_sym, target_day.isoformat(), monthly=False)

    async def fake_fetcher(url: str) -> tuple[int, bytes]:
        if url == target_url:
            return 200, zbytes
        return 404, b""

    try:
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO public.bn_symbols "
                "(symbol, binance_symbol, display_name, status, exchange_status, "
                "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                "ratio_tier, tier_since, updated_at) VALUES "
                "($1, $2, $3, 'active', 'TRADING', $4, $4, $4, 8, 'fast', $4, $4)",
                sym,
                bn_sym,
                f"BF5{tag}",
                day_start - timedelta(days=10),
            )
            await _seed_1m_bucket(conn, sym, bucket, is_final=True)
            # Live has global_account + top_position; top_account comes from archive
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1, $2, 'global_account', 1.2500, 0.556, 0.444, $3), "
                "($1, $2, 'top_position', 1.4500, 0.592, 0.408, $3)",
                ratio_end,
                sym,
                live_receipt,
            )
            rows_1m_before = [
                dict(x)
                for x in await conn.fetch(
                    "SELECT time, price_close, revision_count, "
                    "account_ls_ratio, top_account_ls_ratio "
                    "FROM bn.market_features_1m WHERE symbol = $1 ORDER BY time",
                    sym,
                )
            ]

        async with ArchiveDownloader(tmp_path, fetcher=fake_fetcher) as dl:
            rep = await backfill_5m_range(
                pool,
                target_day,
                target_day,
                now=now_utc,
                work_dir=tmp_path,
                symbols=[sym],
                force=True,
                verify_overlap_day=target_day,
                downloader=dl,
            )
            assert rep["days_processed"] == 1
            assert rep["rows_inserted"] == 1
            assert rep["archive_ratios_updated"] == 1
            ov = rep["overlap_check"]
            assert ov is not None
            assert ov["matched"] == 2
            assert ov["mismatches_count"] == 0
            assert ov["max_abs_diff"] == 0.0

            # Live ratios kept source='live', missing top_account filled from archive!
            async with pool.acquire() as conn:
                r = await conn.fetchrow(
                    "SELECT * FROM bn.market_features_5m "
                    "WHERE symbol = $1 AND time = $2",
                    sym,
                    bucket,
                )
                rows_1m_after = [
                    dict(x)
                    for x in await conn.fetch(
                        "SELECT time, price_close, revision_count, "
                        "account_ls_ratio, top_account_ls_ratio "
                        "FROM bn.market_features_1m WHERE symbol = $1 ORDER BY time",
                        sym,
                    )
                ]
            assert r is not None
            assert r["account_ls_ratio"] == pytest.approx(1.25)
            assert r["account_ls_source"] == "live"
            assert r["account_ls_known_at"] == live_receipt
            assert r["top_position_ls_ratio"] == pytest.approx(1.45)
            assert r["top_position_ls_source"] == "live"
            assert r["top_account_ls_ratio"] == pytest.approx(1.3333)
            assert r["top_account_ls_status"] == "VALID"
            assert r["top_account_ls_time"] == ratio_end
            assert r["top_account_ls_source"] == "archive"
            assert r["top_account_ls_known_at"] == ratio_end + ARCHIVE_RATIO_DELAY
            assert r["ratios_complete"] is True
            assert len(rows_1m_before) == 5
            assert rows_1m_after == rows_1m_before  # 1m rows NEVER touched

            # Re-running backfill on the same day is idempotent (0 updates!)
            rep2 = await backfill_5m_range(
                pool,
                target_day,
                target_day,
                now=now_utc,
                work_dir=tmp_path,
                symbols=[sym],
                force=True,
                downloader=dl,
            )
            assert rep2["rows_inserted"] == 0
            assert rep2["rows_updated"] == 0
            assert rep2["archive_ratios_updated"] == 0
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = $1", sym
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = $1", sym
            )
            await conn.execute("DELETE FROM public.bn_ratios_5m WHERE symbol = $1", sym)
            await conn.execute("DELETE FROM public.bn_symbols WHERE symbol = $1", sym)
            await conn.execute(
                "DELETE FROM public.bn_collector_state WHERE key = $1",
                PROGRESS_STATE_KEY,
            )
        await pool.close()


@REQUIRES_DB
async def test_5m_v2_all_columns_raw_aggregates_null_vs_zero_and_preservation(tmp_path):
    """Verify all 25 v2 columns: 1m & raw aggregates, NULL vs 0, and preservation."""
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    tag = uuid4().hex[:6].upper()
    live_sym = f"V2L{tag}-USDT-SWAP"
    none_sym = f"V2N{tag}-USDT-SWAP"
    nc_sym = f"V2C{tag}-USDT-SWAP"
    old_sym = f"V2O{tag}-USDT-SWAP"
    syms = [live_sym, none_sym, nc_sym, old_sym]

    now_utc = datetime.now(UTC)
    bucket = floor_5m(now_utc - timedelta(hours=2))
    # Old bucket (> 7d ago, no raw rows retained) for backfill NULL-before check
    old_day = (now_utc - timedelta(days=10)).date()
    old_bucket = datetime(old_day.year, old_day.month, old_day.day, 2, 0, tzinfo=UTC)
    nft_early = bucket + timedelta(hours=4)
    nft_late = bucket + timedelta(hours=8)

    try:
        async with pool.acquire() as conn:
            # 1) live_sym: non-monotonic high (m2) / low (m3), mixed obi_10bps_status,
            # OBSERVED liq + raw book/liq/kline/mark rows
            obi_statuses = ["VALID", "UNCOVERED", "VALID", "NO_BAND", "VALID"]
            highs = [105.0, 108.0, 115.0, 107.0, 106.0]
            lows = [99.0, 98.0, 97.0, 91.0, 96.0]
            for i in range(5):
                t = bucket + timedelta(minutes=i)
                await conn.execute(
                    """
                    INSERT INTO bn.market_features_1m (
                        time, symbol,
                        price_open, price_high, price_low, price_close, volume,
                        volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                        trade_count, cvd, cvd_status, trade_status,
                        oi, oi_usd, oi_status,
                        funding_rate, funding_interval_hours, funding_status,
                        basis_mark_index_bps, mark_close, index_close, basis_status,
                        long_liq_usd, short_liq_usd, liq_count, liq_status,
                        bid_depth_10, ask_depth_10, obi,
                        obi_10bps, obi_10bps_status,
                        bid_depth_10bps_usd, ask_depth_10bps_usd, spread_bps,
                        book_status,
                        account_ls_status, top_position_ls_status,
                        top_account_ls_status,
                        coverage, quality, age_seconds, source_flags, is_final
                    ) VALUES (
                        $1, $2, $3, $4, $5, $6, 20.0,
                        2000.0, 1200.0, 800.0, 400.0,
                        20, 1000.0, NULL, 'VALID',
                        500.0, 50000.0, 'VALID',
                        0.0001, 8, 'VALID',
                        $7, 101.0, 100.0, 'VALID',
                        11000.0, 4400.0, 1, 'OBSERVED',
                        $8, $9, $10,
                        $11, $12, $13, $14, $15,
                        'VALID',
                        'VALID', 'VALID', 'VALID',
                        1.0, 1.0, 0, 31, TRUE
                    )
                    """,
                    t,
                    live_sym,
                    100.0 + i,
                    highs[i],
                    lows[i],
                    101.0 + i,
                    [-4.0, 12.0, 3.0, -8.5, 6.0][i],  # basis min=-8.5, max=12.0
                    10000.0 + i * 1000.0,  # bid_depth_10 avg=12000
                    9000.0 + i * 1000.0,  # ask_depth_10 avg=11000
                    0.1 * (i + 1),  # obi avg=0.3, last=0.5
                    0.2 if obi_statuses[i] == "VALID" else None,
                    obi_statuses[i],  # last non-VALID = 'NO_BAND'
                    [30000.0, 18000.0, 25000.0, 12000.0, 20000.0][i],  # min=12000
                    [28000.0, 22000.0, 9500.0, 19000.0, 24000.0][i],  # min=9500
                    [1.5, 2.0, 8.75, 3.0, 2.25][i],  # spread_bps_max=8.75
                )
                # Raw bn_book_1m: minute 1 has NULL 5bps; m1 & m3 bid_exhausted, m2 ask
                await conn.execute(
                    """
                    INSERT INTO public.bn_book_1m (
                        time, symbol, event_time, receipt_timestamp, mid,
                        bid_qty_px_5bps, bid_qty_px_10bps, bid_qty_px_25bps,
                        ask_qty_px_5bps, ask_qty_px_10bps, ask_qty_px_25bps,
                        bid_covered_bps, ask_covered_bps,
                        bid_exhausted, ask_exhausted,
                        depth_source, requested_levels, bids, asks
                    ) VALUES (
                        $1, $2,
                        $1::timestamptz + interval '5 seconds',
                        $1::timestamptz + interval '6 seconds',
                        100.0,
                        $3, 20000.0, $4,
                        $5, 19000.0, $6,
                        $7, $8,
                        $9, $10,
                        'rest', 100, '[]'::jsonb, '[]'::jsonb
                    )
                    """,
                    t,
                    live_sym,
                    [1000.0, None, 3000.0, 2000.0, 4000.0][i],  # avg=2500
                    [10000.0, 12000.0, 14000.0, 16000.0, 18000.0][i],  # avg=14000
                    [1500.0, 2500.0, 3500.0, 4500.0, 5500.0][i],  # avg=3500
                    [20000.0, 22000.0, 24000.0, 26000.0, 28000.0][i],  # avg=24000
                    [30.0, 12.5, 25.0, 18.0, 40.0][i],  # min=12.5
                    [28.0, 22.0, 9.25, 31.0, 35.0][i],  # min=9.25
                    i in (1, 3),  # bid_exhausted_minutes=2
                    i == 2,  # ask_exhausted_minutes=1
                )
                # Raw bn_kline_1m: taker_buy_volume sum = 123.5
                await conn.execute(
                    """
                    INSERT INTO public.bn_kline_1m (
                        time, symbol, open, high, low, close,
                        volume, quote_volume, trade_count,
                        taker_buy_volume, taker_buy_quote_volume,
                        source, receipt_timestamp
                    ) VALUES (
                        $1, $2, 100, 105, 95, 101,
                        50, 5000, 20,
                        $3, 2500, 'ws', $1::timestamptz + interval '61 seconds'
                    )
                    """,
                    t,
                    live_sym,
                    [20.0, 25.5, 30.0, 22.0, 26.0][i],
                )
                # Raw bn_mark_1m: next_funding_time switches on minute 4
                await conn.execute(
                    """
                    INSERT INTO public.bn_mark_1m (
                        time, symbol, mark_price, index_price,
                        funding_rate_est, next_funding_time,
                        event_time, receipt_timestamp
                    ) VALUES (
                        $1, $2, 101, 100, 0.0001, $3,
                        $1::timestamptz + interval '5 seconds',
                        $1::timestamptz + interval '6 seconds'
                    )
                    """,
                    t,
                    live_sym,
                    nft_late if i == 4 else nft_early,
                )

            # Raw bn_liquidations: 2 long (side='sell': 10k, 45k), 1 short (buy: 22k)
            await conn.execute(
                """
                INSERT INTO public.bn_liquidations
                    (time, symbol, side, quantity, price, receipt_timestamp)
                VALUES
                    ($1, $4, 'sell', 100, 100, $1),
                    ($2, $4, 'sell', 450, 100, $2),
                    ($3, $4, 'buy', 220, 100, $3)
                """,
                bucket + timedelta(seconds=10),
                bucket + timedelta(minutes=2, seconds=15),
                bucket + timedelta(minutes=3, seconds=30),
                live_sym,
            )

            # 2) none_sym: NONE_OBSERVED liq, all-VALID obi_10bps_status, 0 exhausted
            for i in range(5):
                t = bucket + timedelta(minutes=i)
                await conn.execute(
                    """
                    INSERT INTO bn.market_features_1m (
                        time, symbol,
                        price_open, price_high, price_low, price_close, volume,
                        volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                        trade_count, cvd, cvd_status, trade_status,
                        oi, oi_usd, oi_status,
                        funding_rate, funding_interval_hours, funding_status,
                        basis_mark_index_bps, mark_close, index_close, basis_status,
                        long_liq_usd, short_liq_usd, liq_count, liq_status,
                        bid_depth_10, ask_depth_10, obi,
                        obi_10bps, obi_10bps_status,
                        bid_depth_10bps_usd, ask_depth_10bps_usd, spread_bps,
                        book_status,
                        account_ls_status, top_position_ls_status,
                        top_account_ls_status,
                        coverage, quality, age_seconds, source_flags, is_final
                    ) VALUES (
                        $1, $2, 100, 102, 99, 101, 10.0,
                        1000.0, 500.0, 500.0, 0.0,
                        10, 0.0, NULL, 'VALID',
                        100.0, 10100.0, 'VALID',
                        0.0001, 8, 'VALID',
                        1.0, 101.0, 100.99, 'VALID',
                        0.0, 0.0, 0, 'NONE_OBSERVED',
                        5000.0, 5000.0, 0.0,
                        0.0, 'VALID', 10000.0, 10000.0, 1.0,
                        'VALID',
                        'VALID', 'VALID', 'VALID',
                        1.0, 1.0, 0, 31, TRUE
                    )
                    """,
                    t,
                    none_sym,
                )
                await conn.execute(
                    """
                    INSERT INTO public.bn_book_1m (
                        time, symbol, event_time, receipt_timestamp, mid,
                        bid_qty_px_5bps, bid_qty_px_10bps, bid_qty_px_25bps,
                        ask_qty_px_5bps, ask_qty_px_10bps, ask_qty_px_25bps,
                        bid_covered_bps, ask_covered_bps,
                        bid_exhausted, ask_exhausted,
                        depth_source, requested_levels, bids, asks
                    ) VALUES (
                        $1, $2,
                        $1::timestamptz + interval '5 seconds',
                        $1::timestamptz + interval '6 seconds',
                        100.0,
                        500.0, 1000.0, 2000.0,
                        500.0, 1000.0, 2000.0,
                        50.0, 50.0,
                        FALSE, FALSE,
                        'rest', 100, '[]'::jsonb, '[]'::jsonb
                    )
                    """,
                    t,
                    none_sym,
                )

            # 3) nc_sym: candles_only (NOT_COLLECTED -> NULL everywhere, never 0!)
            await _seed_1m_bucket(
                conn, nc_sym, bucket, is_final=True, candles_only_mode=True
            )

            # 4) old_sym: 10d-old bucket with OBSERVED liq & VALID book, NO raw rows
            await _seed_1m_bucket(conn, old_sym, old_bucket, is_final=True)

        # Pass 1 on recent bucket
        res1 = await run_5m_pass1(pool, bucket + timedelta(minutes=7, seconds=30))
        assert res1 is not None and res1["rows_inserted"] >= 3

        async with pool.acquire() as conn:
            r_live = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                live_sym,
                bucket,
            )
            r_none = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                none_sym,
                bucket,
            )
            r_nc = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                nc_sym,
                bucket,
            )

        # Verify ALL 25 new columns on live_sym
        assert r_live is not None
        assert r_live["bid_depth_10_avg"] == pytest.approx(12000.0)
        assert r_live["ask_depth_10_avg"] == pytest.approx(11000.0)
        assert r_live["obi_avg"] == pytest.approx(0.3)
        assert r_live["obi_last"] == pytest.approx(0.5)
        assert r_live["spread_bps_max"] == pytest.approx(8.75)
        assert r_live["bid_depth_10bps_usd_min"] == pytest.approx(12000.0)
        assert r_live["ask_depth_10bps_usd_min"] == pytest.approx(9500.0)
        assert r_live["basis_mark_index_bps_min"] == pytest.approx(-8.5)
        assert r_live["basis_mark_index_bps_max"] == pytest.approx(12.0)
        assert r_live["obi_10bps_status"] == "NO_BAND"
        assert r_live["high_minute"] == bucket + timedelta(minutes=2)
        assert r_live["low_minute"] == bucket + timedelta(minutes=3)
        assert r_live["bid_qty_px_5bps"] == pytest.approx(2500.0)
        assert r_live["ask_qty_px_5bps"] == pytest.approx(3500.0)
        assert r_live["bid_qty_px_25bps"] == pytest.approx(14000.0)
        assert r_live["ask_qty_px_25bps"] == pytest.approx(24000.0)
        assert r_live["bid_covered_bps"] == pytest.approx(12.5)
        assert r_live["ask_covered_bps"] == pytest.approx(9.25)
        assert r_live["bid_exhausted_minutes"] == 2
        assert r_live["ask_exhausted_minutes"] == 1
        assert r_live["liq_max_single_usd"] == pytest.approx(45000.0)
        assert r_live["long_liq_count"] == 2
        assert r_live["short_liq_count"] == 1
        assert r_live["taker_buy_volume"] == pytest.approx(123.5)
        assert r_live["next_funding_time"] == nft_late

        # Verify NONE_OBSERVED -> 0 and all-VALID obi_10bps_status -> 'VALID'
        assert r_none is not None
        assert r_none["obi_10bps_status"] == "VALID"
        assert r_none["liq_status"] == "NONE_OBSERVED"
        assert r_none["liq_max_single_usd"] == pytest.approx(0.0)
        assert r_none["long_liq_count"] == 0
        assert r_none["short_liq_count"] == 0
        assert r_none["bid_exhausted_minutes"] == 0
        assert r_none["ask_exhausted_minutes"] == 0

        # Verify NOT_COLLECTED -> NULL everywhere (never 0!)
        assert r_nc is not None
        assert r_nc["obi_10bps_status"] == "NOT_COLLECTED"
        for col in (
            "bid_depth_10_avg",
            "ask_depth_10_avg",
            "obi_avg",
            "obi_last",
            "spread_bps_max",
            "bid_depth_10bps_usd_min",
            "ask_depth_10bps_usd_min",
            "basis_mark_index_bps_min",
            "basis_mark_index_bps_max",
            "bid_qty_px_5bps",
            "ask_qty_px_5bps",
            "bid_qty_px_25bps",
            "ask_qty_px_25bps",
            "bid_covered_bps",
            "ask_covered_bps",
            "bid_exhausted_minutes",
            "ask_exhausted_minutes",
            "liq_max_single_usd",
            "long_liq_count",
            "short_liq_count",
            "taker_buy_volume",
            "next_funding_time",
        ):
            assert r_nc[col] is None, col

        # Pass 2 keeps all v2 columns intact
        ratio_end = bucket + FIVE_MINUTES
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m "
                "(time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp) VALUES "
                "($1, $2, 'global_account', 1.3, 0.565, 0.435, $3)",
                ratio_end,
                live_sym,
                ratio_end + timedelta(minutes=3),
            )
        p2 = await run_5m_pass2(pool, bucket + timedelta(minutes=9, seconds=50))
        assert p2 is not None and p2["rows_updated"] >= 1
        async with pool.acquire() as conn:
            r_p2 = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                live_sym,
                bucket,
            )
        assert r_p2["account_ls_ratio"] == pytest.approx(1.3)
        assert r_p2["liq_max_single_usd"] == pytest.approx(45000.0)
        assert r_p2["bid_qty_px_5bps"] == pytest.approx(2500.0)
        assert r_p2["taker_buy_volume"] == pytest.approx(123.5)
        assert r_p2["next_funding_time"] == nft_late

        # Late re-roll AFTER raw tables are pruned (>7d) MUST preserve existing values!
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM public.bn_book_1m WHERE symbol = $1", live_sym
            )
            await conn.execute(
                "DELETE FROM public.bn_liquidations WHERE symbol = $1", live_sym
            )
            await conn.execute(
                "DELETE FROM public.bn_kline_1m WHERE symbol = $1", live_sym
            )
            await conn.execute(
                "DELETE FROM public.bn_mark_1m WHERE symbol = $1", live_sym
            )
            await conn.execute(
                "UPDATE bn.market_features_1m SET price_close = 119.0 "
                "WHERE symbol = $1 AND time = $2",
                live_sym,
                bucket + timedelta(minutes=4),
            )
        rr = await reroll_5m_buckets(
            pool, {bucket: [live_sym]}, now=bucket + timedelta(minutes=42)
        )
        assert rr is not None and rr["rows_updated"] == 1
        async with pool.acquire() as conn:
            r_rr = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                live_sym,
                bucket,
            )
        assert r_rr["close"] == pytest.approx(119.0)
        assert r_rr["bid_qty_px_5bps"] == pytest.approx(2500.0)
        assert r_rr["bid_exhausted_minutes"] == 2
        assert r_rr["ask_exhausted_minutes"] == 1
        assert r_rr["liq_max_single_usd"] == pytest.approx(45000.0)
        assert r_rr["long_liq_count"] == 2
        assert r_rr["short_liq_count"] == 1
        assert r_rr["taker_buy_volume"] == pytest.approx(123.5)
        assert r_rr["next_funding_time"] == nft_late

        # Backfill on >7d old day with NO raw rows: 1m extras filled, raw extras NULL!
        rep_old = await backfill_5m_range(
            pool,
            old_day,
            old_day,
            now=now_utc,
            work_dir=tmp_path,
            symbols=[old_sym],
            force=True,
            use_archive=False,
        )
        assert rep_old["rows_inserted"] == 1
        async with pool.acquire() as conn:
            r_old = await conn.fetchrow(
                "SELECT * FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                old_sym,
                old_bucket,
            )
        assert r_old is not None
        assert r_old["basis_mark_index_bps_min"] == pytest.approx(2.0)
        assert r_old["basis_mark_index_bps_max"] == pytest.approx(10.0)
        assert r_old["spread_bps_max"] == pytest.approx(3.0)
        assert r_old["bid_depth_10bps_usd_min"] == pytest.approx(20000.0)
        assert r_old["ask_depth_10bps_usd_min"] == pytest.approx(18000.0)
        assert r_old["high_minute"] == old_bucket + timedelta(minutes=4)
        assert r_old["low_minute"] == old_bucket + timedelta(minutes=4)
        # Raw-table extras MUST be NULL (never 0!) when outside 7d retention
        for col in (
            "bid_qty_px_5bps",
            "ask_qty_px_5bps",
            "bid_qty_px_25bps",
            "ask_qty_px_25bps",
            "bid_covered_bps",
            "ask_covered_bps",
            "bid_exhausted_minutes",
            "ask_exhausted_minutes",
            "liq_max_single_usd",
            "long_liq_count",
            "short_liq_count",
            "taker_buy_volume",
            "next_funding_time",
        ):
            assert r_old[col] is None, col
    finally:
        async with pool.acquire() as conn:
            for tbl in (
                "bn.market_features_5m",
                "bn.market_features_1m",
                "public.bn_ratios_5m",
                "public.bn_book_1m",
                "public.bn_liquidations",
                "public.bn_kline_1m",
                "public.bn_mark_1m",
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE symbol = ANY($1::text[])", syms
                )
        await pool.close()


@REQUIRES_DB
async def test_5m_pass1_repair_scan_lock_warning_and_backfill_live_domain_isolation(
    monkeypatch,
):
    """Verify 2h repair scan, restart-gap heal, lock-skip warning, and backfill 2h."""
    assert BN_5M_BACKFILL_LOCK == 420304
    assert BN_5M_BACKFILL_LOCK != BN_5M_LOCK

    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=4)
    tag = uuid4().hex[:6].upper()
    sym = f"GAP{tag}-USDT-SWAP"
    # Anchor to current floored 5m UTC so timestamps are inside 7d retention
    ref_now = floor_5m(datetime.now(UTC))
    b_old = ref_now - timedelta(hours=2, minutes=10)  # backfill domain (< now - 2h)
    b_restart_1 = ref_now - timedelta(minutes=75)  # missing (restart gap)
    b_restart_2 = ref_now - timedelta(minutes=70)  # missing (restart gap)
    b_partial = ref_now - timedelta(minutes=45)  # stuck at minutes_final = 1
    b_missing = ref_now - timedelta(minutes=35)  # missing (skipped pass1)
    b_live_edge = ref_now - timedelta(minutes=25)  # inside live 2h domain

    try:
        async with pool.acquire() as conn:
            # 1) Seed 1 minute of b_partial, write 5m row -> stuck at minutes_final=1
            await conn.execute(
                """
                INSERT INTO bn.market_features_1m (
                    time, symbol, price_open, price_high, price_low, price_close,
                    volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                    trade_count, trade_status, oi, oi_usd, oi_status,
                    funding_rate, funding_interval_hours, funding_status,
                    basis_mark_index_bps, mark_close, index_close, basis_status,
                    liq_status, book_status, obi_10bps_status,
                    account_ls_status, top_position_ls_status, top_account_ls_status,
                    coverage, quality, age_seconds, source_flags, is_final
                ) VALUES (
                    $1, $2, 100, 105, 98, 101,
                    10.0, 1000.0, 600.0, 400.0, 200.0,
                    10, 'VALID', 1000.0, 101000.0, 'VALID',
                    0.0001, 8, 'VALID',
                    2.0, 101.1, 101.0, 'VALID',
                    'NONE_OBSERVED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                    'VALID', 'VALID', 'VALID',
                    1.0, 1.0, 0, 31, TRUE
                )
                """,
                b_partial,
                sym,
            )
        p_init = await run_5m_pass1(pool, b_partial + timedelta(minutes=7, seconds=30))
        assert p_init is not None
        async with pool.acquire() as conn:
            mf_before = await conn.fetchval(
                "SELECT minutes_final FROM bn.market_features_5m "
                "WHERE symbol = $1 AND time = $2",
                sym,
                b_partial,
            )
            assert mf_before == 1

            # Remaining 4 minutes arrive for b_partial (minutes 1..4), plus full
            # buckets for b_missing, b_restart_1, b_restart_2, b_live_edge, b_old.
            for i in range(1, 5):
                await conn.execute(
                    """
                    INSERT INTO bn.market_features_1m (
                        time, symbol, price_open, price_high, price_low, price_close,
                        volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                        trade_count, trade_status, oi, oi_usd, oi_status,
                        funding_rate, funding_interval_hours, funding_status,
                        basis_mark_index_bps, mark_close, index_close, basis_status,
                        liq_status, book_status, obi_10bps_status,
                        account_ls_status, top_position_ls_status,
                        top_account_ls_status,
                        coverage, quality, age_seconds, source_flags, is_final
                    ) VALUES (
                        $1, $2, 100, 106, 97, 102,
                        10.0, 1000.0, 600.0, 400.0, 200.0,
                        10, 'VALID', 1000.0, 102000.0, 'VALID',
                        0.0001, 8, 'VALID',
                        2.0, 102.1, 102.0, 'VALID',
                        'NONE_OBSERVED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                        'VALID', 'VALID', 'VALID',
                        1.0, 1.0, 0, 31, TRUE
                    )
                    """,
                    b_partial + timedelta(minutes=i),
                    sym,
                )
            for b in (b_old, b_restart_1, b_restart_2, b_missing, b_live_edge):
                await _seed_1m_bucket(conn, sym, b, is_final=True)

        # 2) Backfill NEVER touches buckets >= floor_5m(now - 2h) (live writer domain)
        for day in sorted({b_old.date(), b_live_edge.date()}):
            await backfill_5m_day(
                pool,
                day,
                now=ref_now + timedelta(seconds=150),
                symbols=[sym],
                use_archive=False,
            )
        async with pool.acquire() as conn:
            written_by_bf = {
                r["time"]
                for r in await conn.fetch(
                    "SELECT time FROM bn.market_features_5m WHERE symbol = $1", sym
                )
            }
        assert b_old in written_by_bf
        assert b_live_edge not in written_by_bf
        assert b_missing not in written_by_bf
        assert b_restart_1 not in written_by_bf

        # 3) Lock-skip warning when BN_5M_LOCK is held; BN_5M_BACKFILL_LOCK does NOT
        # block live pass1!
        fake_log = MagicMock()
        monkeypatch.setattr(f5m_mod, "log", fake_log)
        pass1_now = ref_now + timedelta(seconds=150)

        async with pool.acquire() as blocker:
            async with blocker.transaction():
                assert await blocker.fetchval(
                    "SELECT pg_try_advisory_xact_lock($1)", BN_5M_LOCK
                )
                assert await run_5m_pass1(pool, pass1_now) is None
                assert (
                    await run_5m_pass2(pool, ref_now + timedelta(seconds=290)) is None
                )
                assert (
                    await reroll_5m_buckets(pool, {b_missing: [sym]}, now=pass1_now)
                    is None
                )

        warn_events = [
            (c.args[0], c.kwargs)
            for c in fake_log.warning.call_args_list
            if c.args and c.args[0] == "bn_features_5m_pass_skipped_lock"
        ]
        warn_passes = {kw["pass_name"] for _, kw in warn_events}
        assert warn_passes == {"pass1", "pass2", "reroll"}
        for _, kw in warn_events:
            assert kw["lock_key"] == BN_5M_LOCK
            assert kw["bucket_start"] < kw["bucket_end"]

        # 4) Holding BN_5M_BACKFILL_LOCK does NOT block live pass1, and pass1 repairs
        # b_partial (1 -> 5) + b_missing + b_restart_1 + b_restart_2 + b_live_edge!
        async with pool.acquire() as bf_blocker:
            async with bf_blocker.transaction():
                assert await bf_blocker.fetchval(
                    "SELECT pg_try_advisory_xact_lock($1)", BN_5M_BACKFILL_LOCK
                )
                with pytest.raises(RuntimeError, match="BN_5M_BACKFILL_LOCK"):
                    await backfill_5m_day(
                        pool,
                        b_old.date(),
                        now=pass1_now,
                        symbols=[sym],
                        use_archive=False,
                    )
                res_heal = await run_5m_pass1(pool, pass1_now)
                assert res_heal is not None
                assert res_heal["repaired_buckets"] >= 5

        async with pool.acquire() as conn:
            rows_5m = {
                r["time"]: r["minutes_final"]
                for r in await conn.fetch(
                    "SELECT time, minutes_final FROM bn.market_features_5m "
                    "WHERE symbol = $1",
                    sym,
                )
            }
        for b in (b_old, b_restart_1, b_restart_2, b_partial, b_missing, b_live_edge):
            assert rows_5m.get(b) == 5, (b, rows_5m.get(b))

        # 5) Second pass1 sees zero remaining holes (repaired_buckets == 0)
        res_clean = await run_5m_pass1(pool, pass1_now)
        assert res_clean is not None and res_clean["repaired_buckets"] == 0
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = $1", sym
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = $1", sym
            )
        await pool.close()


@REQUIRES_DB
async def test_5m_backfill_day_hourly_slices_cutoff_logging_and_idempotent_rerun(
    monkeypatch,
):
    """backfill_5m_day splits into 24 1h slices, respects 2h cutoff, is idempotent."""
    # 1) Pure slice helper checks
    d0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    full_slices = iter_day_slices(d0, d0 + timedelta(days=1))
    assert len(full_slices) == 24
    assert full_slices[0] == (d0, d0 + timedelta(hours=1))
    assert full_slices[-1] == (d0 + timedelta(hours=23), d0 + timedelta(days=1))
    assert all(b - a == timedelta(hours=1) for a, b in full_slices)
    assert iter_day_slices(d0, d0) == []

    cutoff_slices = iter_day_slices(d0, d0 + timedelta(hours=13, minutes=15))
    assert len(cutoff_slices) == 14
    assert cutoff_slices[-1] == (
        d0 + timedelta(hours=13),
        d0 + timedelta(hours=13, minutes=15),
    )

    # 2) Real DB: 24 slices, cutoff respected, per-slice timing logged, idempotent
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    tag = uuid4().hex[:6].upper()
    sym_full = f"SLC1{tag}-USDT-SWAP"
    sym_cut = f"SLC2{tag}-USDT-SWAP"
    syms = [sym_full, sym_cut]
    target_day = (datetime.now(UTC) - timedelta(days=2)).date()
    day_start = datetime(target_day.year, target_day.month, target_day.day, tzinfo=UTC)

    full_buckets = [
        day_start,
        day_start + timedelta(hours=11, minutes=30),
        day_start + timedelta(hours=23, minutes=55),
    ]
    cut_before = day_start + timedelta(hours=13, minutes=10)
    cut_at = day_start + timedelta(hours=13, minutes=15)  # == live_cutoff -> excluded
    cut_after = day_start + timedelta(hours=14, minutes=0)

    recorded_slices: list[tuple[datetime, datetime]] = []
    real_upsert = f5m_bf_mod.upsert_5m_range

    async def _spy_upsert(conn, start, end, **kwargs):
        recorded_slices.append((start, end))
        return await real_upsert(conn, start, end, **kwargs)

    fake_log = MagicMock()
    monkeypatch.setattr(f5m_bf_mod, "upsert_5m_range", _spy_upsert)
    monkeypatch.setattr(f5m_bf_mod, "log", fake_log)

    try:
        async with pool.acquire() as conn:
            for b in full_buckets:
                await _seed_1m_bucket(conn, sym_full, b, is_final=True)
            for b in (cut_before, cut_at, cut_after):
                await _seed_1m_bucket(conn, sym_cut, b, is_final=True)

        # Full historical day -> exactly 24 1h slices + 24 timing log entries
        now_full = day_start + timedelta(days=2)
        res1 = await backfill_5m_day(
            pool,
            target_day,
            now=now_full,
            symbols=[sym_full],
            use_archive=False,
        )
        assert res1["slices"] == 24
        assert res1["rows_inserted"] == 3
        assert res1["rows_updated"] == 0
        assert len(recorded_slices) == 24
        assert recorded_slices == iter_day_slices(
            day_start, day_start + timedelta(days=1)
        )
        slice_logs = [
            c.kwargs
            for c in fake_log.info.call_args_list
            if c.args and c.args[0] == "bn_features_5m_backfill_slice"
        ]
        assert len(slice_logs) == 24
        assert all(
            isinstance(kw["elapsed_ms"], float) and kw["elapsed_ms"] >= 0
            for kw in slice_logs
        )

        # Idempotent re-run -> 24 slices again, 0 inserts/updates, revision_count == 0
        recorded_slices.clear()
        res2 = await backfill_5m_day(
            pool,
            target_day,
            now=now_full,
            symbols=[sym_full],
            use_archive=False,
        )
        assert res2["slices"] == 24
        assert res2["rows_inserted"] == 0
        assert res2["rows_updated"] == 0
        assert len(recorded_slices) == 24
        async with pool.acquire() as conn:
            full_rows = await conn.fetch(
                "SELECT time, revision_count FROM bn.market_features_5m "
                "WHERE symbol = $1 ORDER BY time",
                sym_full,
            )
        assert [r["time"] for r in full_rows] == full_buckets
        assert all(r["revision_count"] == 0 for r in full_rows)

        # Partial day with live cutoff = 13:15 (now = 15:18) -> 14 slices, >=13:15 off
        recorded_slices.clear()
        now_cut = day_start + timedelta(hours=15, minutes=18)
        res_cut = await backfill_5m_day(
            pool,
            target_day,
            now=now_cut,
            symbols=[sym_cut],
            use_archive=False,
        )
        assert res_cut["slices"] == 14
        assert res_cut["rows_inserted"] == 1
        assert len(recorded_slices) == 14
        assert all(end <= cut_at for _, end in recorded_slices)
        assert recorded_slices[-1] == (day_start + timedelta(hours=13), cut_at)

        async with pool.acquire() as conn:
            cut_times = [
                r["time"]
                for r in await conn.fetch(
                    "SELECT time FROM bn.market_features_5m WHERE symbol = $1",
                    sym_cut,
                )
            ]
        assert cut_times == [cut_before]
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])", syms
            )
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])", syms
            )
        await pool.close()


@REQUIRES_DB
async def test_5m_spot_sums_share_premium_partial_pass2_bounded_repair_and_spot_only(
    monkeypatch,
):
    """Real DB: 5m spot sums, share from sums, 1000X prem, partial=MISSING,
    PENDING->VALID/MISSING on Pass 2, bounded 2h NULL repair, and --spot-only."""
    from backend.binance import features_5m_backfill as bf_mod
    from backend.binance.features_5m_backfill import (
        SPOT_PROGRESS_STATE_KEY,
        backfill_5m_spot_day,
        backfill_5m_spot_range,
    )

    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=4)
    tag = uuid4().hex[:6].upper()
    sym_valid = f"SPV{tag}-USDT-SWAP"
    sym_mult = f"SPM{tag}-USDT-SWAP"
    sym_part = f"SPP{tag}-USDT-SWAP"
    sym_pend = f"SPW{tag}-USDT-SWAP"
    sym_nopair = f"SPN{tag}-USDT-SWAP"
    sym_zero = f"SPZ{tag}-USDT-SWAP"
    sym_del = f"SPD{tag}-USDT-SWAP"
    syms = [sym_valid, sym_mult, sym_part, sym_pend, sym_nopair, sym_zero, sym_del]

    # Pick historical day (10 days ago) for --spot-only + live buckets for Pass 1/2
    ref_now = floor_5m(datetime.now(UTC))
    b_live = ref_now - timedelta(minutes=5)  # just-finished live bucket
    b_repair_in = ref_now - timedelta(minutes=40)  # inside 2h repair window
    b_repair_out = ref_now - timedelta(hours=3)  # outside 2h repair window!

    hist_day = (ref_now - timedelta(days=10)).date()
    hist_start = datetime(hist_day.year, hist_day.month, hist_day.day, tzinfo=UTC)
    b_hist = hist_start + timedelta(hours=2)  # 02:00..02:05
    b_hist_del = hist_start + timedelta(hours=2, minutes=5)  # 02:05..02:10

    async def _seed_1m_custom(
        conn, sym: str, bucket: datetime, vols: list[float], closes: list[float]
    ) -> None:
        for i in range(5):
            v = vols[i]
            c = closes[i]
            await conn.execute(
                """
                INSERT INTO bn.market_features_1m (
                    time, symbol, price_open, price_high, price_low, price_close,
                    volume, volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
                    trade_count, trade_status, oi, oi_usd, oi_status,
                    funding_rate, funding_interval_hours, funding_status,
                    basis_mark_index_bps, mark_close, index_close, basis_status,
                    liq_status, book_status, obi_10bps_status,
                    account_ls_status, top_position_ls_status, top_account_ls_status,
                    coverage, quality, age_seconds, source_flags, is_final
                ) VALUES (
                    $1, $2, $4, $4, $4, $4,
                    $3::double precision, $3::double precision,
                    $3::double precision * 0.5, $3::double precision * 0.5, 0.0,
                    CASE WHEN $3::double precision > 0 THEN 10 ELSE 0 END,
                    CASE WHEN $3::double precision > 0 THEN 'VALID' ELSE 'ZERO' END,
                    1000.0, 100000.0, 'VALID',
                    0.0001, 8, 'VALID',
                    2.0, $4, $4, 'VALID',
                    'NONE_OBSERVED', 'NOT_COLLECTED', 'NOT_COLLECTED',
                    'VALID', 'VALID', 'VALID',
                    1.0, 1.0, 0, 31, TRUE
                )
                """,
                bucket + timedelta(minutes=i),
                sym,
                v,
                c,
            )

    async def _seed_spot(
        conn,
        sym: str,
        spot_sym: str,
        bucket: datetime,
        indices: list[int],
        qvols: list[float],
        buys: list[float],
        closes: list[float],
        trades: list[int],
    ) -> None:
        for i, qv, bv, cl, tr in zip(indices, qvols, buys, closes, trades):
            ts = bucket + timedelta(minutes=i)
            await conn.execute(
                "INSERT INTO public.bn_spot_kline_1m ("
                "time, symbol, spot_symbol, open, high, low, close, "
                "quote_volume, trades, taker_buy_quote_volume, received_at"
                ") VALUES ($1,$2,$3,$4,$4,$4,$4,$5,$6,$7,$8)",
                ts,
                sym,
                spot_sym,
                cl,
                qv,
                tr,
                bv,
                ts + timedelta(seconds=61),
            )

    try:
        async with pool.acquire() as conn:
            # Register spot pairs (sym_nopair intentionally omitted)
            early = hist_start - timedelta(days=30)
            await conn.execute(
                "INSERT INTO public.bn_spot_pairs ("
                "perp_symbol, spot_symbol, multiplier, source, status, "
                "first_kline_at, delisted_at, validated_at, updated_at"
                ") VALUES "
                "($1, $2, 1, 'exact', 'VALID', $13, NULL, $14, $14), "
                "($3, $4, 1000, 'constituents', 'VALID', $13, NULL, $14, $14), "
                "($5, $6, 1, 'exact', 'VALID', $13, NULL, $14, $14), "
                "($7, $8, 1, 'exact', 'VALID', $13, NULL, $14, $14), "
                "($9, $10, 1, 'exact', 'VALID', $13, NULL, $14, $14), "
                "($11, $12, 1, 'exact', 'DELISTED', $13, $15, $14, $14)",
                sym_valid,
                f"V{tag}USDT",
                sym_mult,
                f"M{tag}USDT",
                sym_part,
                f"P{tag}USDT",
                sym_pend,
                f"W{tag}USDT",
                sym_zero,
                f"Z{tag}USDT",
                sym_del,
                f"D{tag}USDT",
                early,
                ref_now,
                # active for b_hist, delisted for b_hist_del
                b_hist + timedelta(minutes=4),
            )

            # 1) Uneven minute volumes for sym_valid on b_live:
            #    min0: spot=900, perp=100 (1m share 0.90)
            #    min1..4: spot=25, perp=225 (1m share 0.10)
            #    Mean of 1m shares = 0.26, 5m SUM share = 1000/(1000+1000) = 0.50!
            await _seed_1m_custom(
                conn,
                sym_valid,
                b_live,
                [100.0, 225.0, 225.0, 225.0, 225.0],
                [100.0, 101.0, 102.0, 103.0, 105.0],
            )
            await _seed_spot(
                conn,
                sym_valid,
                f"V{tag}USDT",
                b_live,
                [0, 1, 2, 3, 4],
                [900.0, 25.0, 25.0, 25.0, 25.0],
                [600.0, 15.0, 15.0, 15.0, 15.0],  # sum buy=660 -> delta=1320-1000=320
                # last close=100 vs perp=105 -> +0.05
                [99.0, 100.0, 101.0, 102.0, 100.0],
                [10, 2, 3, 4, 5],  # sum trades=24
            )

            # 1000X multiplier on b_live: perp 10.2 vs spot 0.01*1000 -> +0.02
            await _seed_1m_custom(conn, sym_mult, b_live, [500.0] * 5, [10.2] * 5)
            await _seed_spot(
                conn,
                sym_mult,
                f"M{tag}USDT",
                b_live,
                [0, 1, 2, 3, 4],
                [500.0] * 5,
                [300.0] * 5,
                [0.01] * 5,
                [5] * 5,
            )

            # Partial bucket (4/5 spot rows) on b_hist -> MISSING (all numbers NULL)
            await _seed_1m_custom(conn, sym_part, b_hist, [200.0] * 5, [50.0] * 5)
            await _seed_spot(
                conn,
                sym_part,
                f"P{tag}USDT",
                b_hist,
                [0, 1, 2, 3],
                [200.0] * 4,
                [100.0] * 4,
                [50.0] * 4,
                [5] * 4,
            )

            # Zero-volume VALID bucket on b_live -> share NULL, vol=0, delta=0
            await _seed_1m_custom(conn, sym_zero, b_live, [0.0] * 5, [10.0] * 5)
            await _seed_spot(
                conn,
                sym_zero,
                f"Z{tag}USDT",
                b_live,
                [0, 1, 2, 3, 4],
                [0.0] * 5,
                [0.0] * 5,
                [10.0] * 5,
                [0] * 5,
            )

            # NO_SPOT_PAIR on b_live -> all numbers NULL (never 0)
            await _seed_1m_custom(conn, sym_nopair, b_live, [100.0] * 5, [10.0] * 5)

            # Pending bucket on b_live (4/5 spot rows at Pass 1; 5th before Pass 2)
            await _seed_1m_custom(conn, sym_pend, b_live, [100.0] * 5, [20.0] * 5)
            await _seed_spot(
                conn,
                sym_pend,
                f"W{tag}USDT",
                b_live,
                [0, 1, 2, 3],
                [100.0] * 4,
                [60.0] * 4,
                [20.0] * 4,
                [4] * 4,
            )

            # Bounded 2h NULL repair check: seed pre-S3 5m rows (spot_status=NULL)
            # inside 2h (b_repair_in) and outside 2h (b_repair_out)
            for b_rep in (b_repair_in, b_repair_out):
                await _seed_1m_custom(conn, sym_valid, b_rep, [100.0] * 5, [100.0] * 5)
                await _seed_spot(
                    conn,
                    sym_valid,
                    f"V{tag}USDT",
                    b_rep,
                    [0, 1, 2, 3, 4],
                    [100.0] * 5,
                    [50.0] * 5,
                    [100.0] * 5,
                    [2] * 5,
                )
                await conn.execute(
                    "INSERT INTO bn.market_features_5m "
                    "(symbol, time, open, high, low, close, volume_usd, "
                    "minutes_final, ratios_complete, spot_status) "
                    "VALUES ($1, $2, 100, 100, 100, 100, 500, 5, TRUE, NULL)",
                    sym_valid,
                    b_rep,
                )

            # Historical 5m rows with spot_status=NULL for --spot-only backfill test
            await _seed_1m_custom(conn, sym_del, b_hist, [200.0] * 5, [10.0] * 5)
            await _seed_1m_custom(conn, sym_del, b_hist_del, [200.0] * 5, [10.0] * 5)
            await _seed_spot(
                conn,
                sym_del,
                f"D{tag}USDT",
                b_hist,
                [0, 1, 2, 3, 4],
                [300.0] * 5,
                [200.0] * 5,
                [10.0] * 5,
                [6] * 5,
            )
            for sym_h, b_h, vol_h, close_h in (
                (sym_part, b_hist, 1000.0, 50.0),
                (sym_del, b_hist, 1000.0, 10.0),
                (sym_del, b_hist_del, 1000.0, 10.0),
            ):
                await conn.execute(
                    "INSERT INTO bn.market_features_5m "
                    "(symbol, time, open, high, low, close, volume_usd, "
                    "oi, minutes_final, ratios_complete, spot_status) "
                    "VALUES ($1, $2, $4, $4, $4, $4, $3, 7777.0, 5, TRUE, NULL)",
                    sym_h,
                    b_h,
                    vol_h,
                    close_h,
                )

        # Run Pass 1 at ref_now + 150s (:02:30 after b_live ended)
        p1 = await run_5m_pass1(pool, ref_now + timedelta(seconds=150))
        assert p1 is not None

        async with pool.acquire() as conn:
            live_rows = {
                r["symbol"]: dict(r)
                for r in await conn.fetch(
                    "SELECT symbol, spot_status, spot_volume_usd, spot_taker_buy_usd, "
                    "spot_delta_usd, spot_trades, spot_share, spot_premium "
                    "FROM bn.market_features_5m "
                    "WHERE symbol = ANY($1::text[]) AND time = $2",
                    syms,
                    b_live,
                )
            }
            rep_in = await conn.fetchval(
                "SELECT spot_status FROM bn.market_features_5m "
                "WHERE symbol = $1 AND time = $2",
                sym_valid,
                b_repair_in,
            )
            rep_out = await conn.fetchval(
                "SELECT spot_status FROM bn.market_features_5m "
                "WHERE symbol = $1 AND time = $2",
                sym_valid,
                b_repair_out,
            )

        # Verify 5m sums, 5m sum share (0.50, NOT mean 0.26), last-min premium
        assert live_rows[sym_valid]["spot_status"] == "VALID"
        assert live_rows[sym_valid]["spot_volume_usd"] == pytest.approx(1000.0)
        assert live_rows[sym_valid]["spot_taker_buy_usd"] == pytest.approx(660.0)
        assert live_rows[sym_valid]["spot_delta_usd"] == pytest.approx(320.0)
        assert live_rows[sym_valid]["spot_trades"] == 24
        assert live_rows[sym_valid]["spot_share"] == pytest.approx(0.50)
        assert live_rows[sym_valid]["spot_premium"] == pytest.approx(0.05)

        assert live_rows[sym_mult]["spot_status"] == "VALID"
        assert live_rows[sym_mult]["spot_premium"] == pytest.approx(0.02)

        assert live_rows[sym_zero]["spot_status"] == "VALID"
        assert live_rows[sym_zero]["spot_volume_usd"] == 0.0
        assert live_rows[sym_zero]["spot_share"] is None

        assert live_rows[sym_nopair]["spot_status"] == "NO_SPOT_PAIR"
        assert live_rows[sym_nopair]["spot_volume_usd"] is None
        assert live_rows[sym_nopair]["spot_trades"] is None

        assert live_rows[sym_pend]["spot_status"] == "PENDING"
        assert live_rows[sym_pend]["spot_volume_usd"] is None

        # Bounded 2h repair: repaired inside 2h, NEVER touched outside 2h!
        assert rep_in == "VALID"
        assert rep_out is None

        # Late 5th spot minute arrives for sym_pend -> Pass 2 promotes PENDING -> VALID
        async with pool.acquire() as conn:
            await _seed_spot(
                conn,
                sym_pend,
                f"W{tag}USDT",
                b_live,
                [4],
                [100.0],
                [60.0],
                [20.0],
                [4],
            )
        p2 = await run_5m_pass2(pool, ref_now + timedelta(seconds=290))
        assert p2 is not None
        async with pool.acquire() as conn:
            pend_after = await conn.fetchrow(
                "SELECT spot_status, spot_volume_usd, spot_trades, spot_share "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_pend,
                b_live,
            )
        assert pend_after["spot_status"] == "VALID"
        assert pend_after["spot_volume_usd"] == pytest.approx(500.0)
        assert pend_after["spot_trades"] == 20
        assert pend_after["spot_share"] == pytest.approx(0.5)

        # Run --spot-only backfill (hour slices + idempotent + non-spot untouched)
        recorded_slices: list[tuple[datetime, datetime]] = []
        orig_patch = bf_mod.patch_spot_5m_range

        async def _spy_patch(conn, s, e, **kw):
            recorded_slices.append((s, e))
            return await orig_patch(conn, s, e, **kw)

        monkeypatch.setattr(bf_mod, "patch_spot_5m_range", _spy_patch)
        res_spot = await backfill_5m_spot_day(
            pool,
            hist_day,
            now=ref_now + timedelta(seconds=150),
            symbols=[sym_part, sym_del],
        )
        assert res_spot["slices"] == 24
        assert len(recorded_slices) == 24
        assert res_spot["rows_updated"] == 3

        async with pool.acquire() as conn:
            h_part = await conn.fetchrow(
                "SELECT oi, spot_status, spot_volume_usd, revision_count "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_part,
                b_hist,
            )
            h_del_ok = await conn.fetchrow(
                "SELECT oi, spot_status, spot_volume_usd, spot_delta_usd, "
                "spot_trades, spot_share, spot_premium, revision_count "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_del,
                b_hist,
            )
            h_del_post = await conn.fetchrow(
                "SELECT oi, spot_status, spot_volume_usd, revision_count "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_del,
                b_hist_del,
            )
        # Non-spot oi column untouched (7777.0)
        assert h_part["oi"] == pytest.approx(7777.0)
        assert h_part["spot_status"] == "MISSING"
        assert h_part["spot_volume_usd"] is None

        assert h_del_ok["oi"] == pytest.approx(7777.0)
        assert h_del_ok["spot_status"] == "VALID"
        assert h_del_ok["spot_volume_usd"] == pytest.approx(1500.0)
        assert h_del_ok["spot_delta_usd"] == pytest.approx(500.0)
        assert h_del_ok["spot_trades"] == 30
        assert h_del_ok["spot_share"] == pytest.approx(1500.0 / 2500.0)
        assert h_del_ok["spot_premium"] == pytest.approx(0.0)

        assert h_del_post["oi"] == pytest.approx(7777.0)
        assert h_del_post["spot_status"] == "NO_SPOT_PAIR"
        assert h_del_post["spot_volume_usd"] is None

        # Idempotent re-run updates 0 rows and keeps revision_count unchanged
        res_spot_2 = await backfill_5m_spot_range(
            pool,
            hist_day,
            hist_day,
            now=ref_now + timedelta(seconds=150),
            symbols=[sym_part, sym_del],
            force=True,
        )
        assert res_spot_2["rows_updated"] == 0
        async with pool.acquire() as conn:
            rev_after = await conn.fetchval(
                "SELECT revision_count FROM bn.market_features_5m "
                "WHERE symbol = $1 AND time = $2",
                sym_del,
                b_hist,
            )
            assert rev_after == h_del_ok["revision_count"]
            assert SPOT_PROGRESS_STATE_KEY == "features_5m_spot_backfill_progress"
    finally:
        async with pool.acquire() as conn:
            for tbl, col in (
                ("bn.market_features_5m", "symbol"),
                ("bn.market_features_1m", "symbol"),
                ("public.bn_spot_kline_1m", "symbol"),
                ("public.bn_spot_pairs", "perp_symbol"),
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE {col} = ANY($1::text[])", syms
                )
        await pool.close()


@REQUIRES_DB
async def test_5m_backfill_decompresses_compressed_7d_chunk_and_patches_spot_exact(
    monkeypatch,
):
    """Real TimescaleDB: compressed 7-day chunk (2026-11-05..11-12) is decompressed
    by overlap query, slice 00:00-01:00 and 01:00-02:00 both update exact spot cols,
    adjacent 7-day chunk stays compressed until backfilled via non-spot path too."""
    from backend.binance import features_5m_backfill as bf_mod
    from backend.binance.features_5m_backfill import (
        backfill_5m_spot_day,
        decompress_overlapping_5m_chunks,
    )

    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=4)
    tag = uuid4().hex[:6].upper()
    sym_valid = f"CMPV{tag}-USDT-SWAP"
    sym_nopair = f"CMPN{tag}-USDT-SWAP"
    syms = [sym_valid, sym_nopair]

    # Exact prod chunk geometry: 2026-11-05 is Thursday -> 7d chunk [11-05, 11-12),
    # adjacent chunk [11-12, 11-19).
    day_a = date(2026, 11, 5)
    day_b = date(2026, 11, 12)
    start_a = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    start_b = datetime(2026, 11, 12, 0, 0, tzinfo=UTC)
    now_run = datetime(2026, 12, 28, 12, 52, tzinfo=UTC)

    # All 12 buckets of slice 0 (00:00..00:55), 2 buckets of slice 1 (01:00, 01:05),
    # plus 1 bucket on 2026-11-06 00:00 (multi-day inside same 7d chunk A)
    slice0_buckets = [start_a + timedelta(minutes=5 * i) for i in range(12)]
    slice1_buckets = [
        start_a + timedelta(hours=1),
        start_a + timedelta(hours=1, minutes=5),
    ]
    day2_bucket = start_a + timedelta(days=1)
    chunk_a_buckets = [*slice0_buckets, *slice1_buckets, day2_bucket]

    try:
        async with pool.acquire() as conn:
            # Ensure target chunks are uncompressed before seeding
            await decompress_overlapping_5m_chunks(
                conn, start_a, start_b + timedelta(days=7)
            )
            await conn.execute(
                "INSERT INTO public.bn_spot_pairs ("
                "perp_symbol, spot_symbol, multiplier, source, status, "
                "first_kline_at, delisted_at, validated_at, updated_at"
                ") VALUES ($1, $2, 1, 'exact', 'VALID', $3, NULL, $4, $4)",
                sym_valid,
                f"CV{tag}USDT",
                datetime(2025, 4, 24, 0, 0, tzinfo=UTC),
                now_run,
            )

            # Seed Chunk A (11-05..11-12) 5m rows with spot_status=NULL & oi=4321
            for b in chunk_a_buckets:
                for sym in syms:
                    await conn.execute(
                        "INSERT INTO bn.market_features_5m "
                        "(symbol, time, open, high, low, close, volume_usd, "
                        "oi, minutes_final, ratios_complete, spot_status) "
                        "VALUES ($1, $2, 100.0, 106.0, 99.0, 105.0, 1000.0, "
                        "4321.0, 5, TRUE, NULL)",
                        sym,
                        b,
                    )
                # Seed 5 spot 1m klines for sym_valid on every bucket in Chunk A:
                # min 0..4 quote_volume = [500, 100, 100, 100, 200] -> sum = 1000
                # taker_buy_qvol = [350, 60, 60, 60, 120] -> sum = 650
                # delta = 2*650 - 1000 = +300; trades = [10,2,3,4,6] -> sum = 25
                # last close = 100.0 vs perp close 105.0 -> premium = +0.05
                # share = 1000 / (1000 + 1000) = 0.50
                for idx, (qv, bv, cl, tr) in enumerate(
                    (
                        (500.0, 350.0, 99.0, 10),
                        (100.0, 60.0, 99.5, 2),
                        (100.0, 60.0, 100.0, 3),
                        (100.0, 60.0, 100.5, 4),
                        (200.0, 120.0, 100.0, 6),
                    )
                ):
                    ts = b + timedelta(minutes=idx)
                    await conn.execute(
                        "INSERT INTO public.bn_spot_kline_1m ("
                        "time, symbol, spot_symbol, open, high, low, close, "
                        "quote_volume, trades, taker_buy_quote_volume, received_at"
                        ") VALUES ($1,$2,$3,$4,$4,$4,$4,$5,$6,$7,$8)",
                        ts,
                        sym_valid,
                        f"CV{tag}USDT",
                        cl,
                        qv,
                        tr,
                        bv,
                        now_run,
                    )

            # Seed Chunk B (11-12..11-19) 1m + 5m row to test non-spot backfill path
            for sym in syms:
                await _seed_1m_bucket(conn, sym, start_b, is_final=True)
                await conn.execute(
                    "INSERT INTO bn.market_features_5m "
                    "(symbol, time, open, high, low, close, volume_usd, "
                    "oi, minutes_final, ratios_complete, spot_status) "
                    "VALUES ($1, $2, 100.0, 105.0, 99.0, 101.0, 5000.0, "
                    "1000.0, 5, TRUE, NULL)",
                    sym,
                    start_b,
                )

            # Explicitly compress BOTH 7-day chunks (reproducing prod state!)
            chunk_rows = await conn.fetch(
                "SELECT format('%I.%I', chunk_schema, chunk_name) AS ident, "
                "range_start, range_end "
                "FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'bn' "
                "AND hypertable_name = 'market_features_5m' "
                "AND range_start >= $1 AND range_start <= $2 "
                "ORDER BY range_start",
                start_a,
                start_b,
            )
            assert len(chunk_rows) == 2
            chunk_a_ident = str(chunk_rows[0]["ident"])
            chunk_b_ident = str(chunk_rows[1]["ident"])
            assert (chunk_rows[0]["range_end"] - chunk_rows[0]["range_start"]) == (
                timedelta(days=7)
            )
            for ident in (chunk_a_ident, chunk_b_ident):
                await conn.execute(
                    "SELECT public.compress_chunk($1::regclass, "
                    "if_not_compressed => true)",
                    ident,
                )

            # Prove old show_chunks(older_than => day_end, newer_than => day_start)
            # returned 0 chunks for a 7-day chunk!
            old_match = await conn.fetch(
                "SELECT public.show_chunks('bn.market_features_5m', "
                "older_than => $1::timestamptz, newer_than => $2::timestamptz)",
                start_a + timedelta(days=1, microseconds=1),
                start_a - timedelta(microseconds=1),
            )
            assert old_match == []

        # Spy per-slice results on backfill_5m_spot_day(2026-11-05)
        slice_results: dict[datetime, dict[str, int]] = {}
        orig_patch = bf_mod.patch_spot_5m_range

        async def _spy_patch(conn, s, e, **kw):
            out = await orig_patch(conn, s, e, **kw)
            slice_results[s] = out
            return out

        monkeypatch.setattr(bf_mod, "patch_spot_5m_range", _spy_patch)

        res_a = await backfill_5m_spot_day(pool, day_a, now=now_run, symbols=syms)
        assert res_a["slices"] == 24
        # Slice 0 (2026-11-05 00:00-01:00): MUST scan & update all 24 rows (12 * 2)!
        assert slice_results[start_a] == {"rows_scanned": 24, "rows_updated": 24}
        # Slice 1 (2026-11-05 01:00-02:00): MUST scan & update all 4 rows (2 * 2)!
        assert slice_results[start_a + timedelta(hours=1)] == {
            "rows_scanned": 4,
            "rows_updated": 4,
        }
        assert res_a["rows_scanned"] == 28
        assert res_a["rows_updated"] == 28

        async with pool.acquire() as conn:
            # Chunk A is now decompressed; adjacent Chunk B stayed compressed!
            comp_state = {
                str(r["ident"]): bool(r["is_compressed"])
                for r in await conn.fetch(
                    "SELECT format('%I.%I', chunk_schema, chunk_name) AS ident, "
                    "is_compressed FROM timescaledb_information.chunks "
                    "WHERE hypertable_schema = 'bn' "
                    "AND hypertable_name = 'market_features_5m' "
                    "AND range_start >= $1 AND range_start <= $2",
                    start_a,
                    start_b,
                )
            }
            assert comp_state[chunk_a_ident] is False
            assert comp_state[chunk_b_ident] is True

            # Verify hand-computed values on 2026-11-05 00:00 for VALID & NO_SPOT_PAIR
            row_v = await conn.fetchrow(
                "SELECT oi, spot_status, spot_volume_usd, spot_taker_buy_usd, "
                "spot_delta_usd, spot_trades, spot_share, spot_premium "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_valid,
                start_a,
            )
            row_n = await conn.fetchrow(
                "SELECT oi, spot_status, spot_volume_usd, spot_taker_buy_usd, "
                "spot_delta_usd, spot_trades, spot_share, spot_premium "
                "FROM bn.market_features_5m WHERE symbol = $1 AND time = $2",
                sym_nopair,
                start_a,
            )
        assert row_v["oi"] == pytest.approx(4321.0)
        assert row_v["spot_status"] == "VALID"
        assert row_v["spot_volume_usd"] == pytest.approx(1000.0)
        assert row_v["spot_taker_buy_usd"] == pytest.approx(650.0)
        assert row_v["spot_delta_usd"] == pytest.approx(300.0)
        assert row_v["spot_trades"] == 25
        assert row_v["spot_share"] == pytest.approx(0.50)
        assert row_v["spot_premium"] == pytest.approx(0.05)

        assert row_n["oi"] == pytest.approx(4321.0)
        assert row_n["spot_status"] == "NO_SPOT_PAIR"
        assert row_n["spot_volume_usd"] is None
        assert row_n["spot_taker_buy_usd"] is None
        assert row_n["spot_delta_usd"] is None
        assert row_n["spot_trades"] is None
        assert row_n["spot_share"] is None
        assert row_n["spot_premium"] is None

        # Non-spot backfill_5m_day on 2026-11-12 ALSO decompresses compressed Chunk B!
        res_b = await backfill_5m_day(
            pool, day_b, now=now_run, symbols=syms, use_archive=False
        )
        assert res_b["rows_updated"] >= 2
        async with pool.acquire() as conn:
            comp_b = await conn.fetchval(
                "SELECT is_compressed FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'bn' "
                "AND hypertable_name = 'market_features_5m' "
                "AND range_start = $1",
                start_b,
            )
            assert comp_b is False
    finally:
        async with pool.acquire() as conn:
            await decompress_overlapping_5m_chunks(
                conn, start_a, start_b + timedelta(days=7)
            )
            for tbl, col in (
                ("bn.market_features_5m", "symbol"),
                ("bn.market_features_1m", "symbol"),
                ("public.bn_spot_kline_1m", "symbol"),
                ("public.bn_spot_pairs", "perp_symbol"),
            ):
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE {col} = ANY($1::text[])", syms
                )
        await pool.close()

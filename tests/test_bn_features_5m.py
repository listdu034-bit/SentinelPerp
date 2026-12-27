"""Unit & TimescaleDB integration tests for bn.market_features_5m (doc 87 step 3)."""

from __future__ import annotations

import asyncio
import io
import os
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import pytest

from backend.binance import features_main as main_mod
from backend.binance.features_5m import (
    ARCHIVE_RATIO_DELAY,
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
    backfill_5m_range,
    compare_live_vs_archive_ratios,
    extract_archive_ratio_tuples,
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
    try:
        await conn.execute(mig)
        await conn.execute(mig)  # idempotent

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

        # Safe rollback + clean remigrate
        await conn.execute(rb)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_5m')") is None
        )
        await conn.execute(mig)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_5m')")
            is not None
        )
    finally:
        await conn.execute(mig)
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

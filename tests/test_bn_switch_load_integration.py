"""512-coin x 72h load benchmark for Step S8 Binance venue (spec §7)."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter

import asyncpg
import pytest

from backend.api.routes.desk import (
    _read_slow_snapshot,
    read_desk,
)
from backend.api.routes.library_cycles import STATS, list_cycles
from backend.config.settings import Settings
from backend.features.cross_section import (
    POINT_QUERY,
    aggregate_query,
    cross_section,
    read_bounds,
    settle_from,
)
from backend.features.rolling_read import read_rolling
from backend.library.open_cycles import read_open_cycles

log = logging.getLogger(__name__)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
NUM_COINS = 512
HOURS = 72
BATCH_COINS = 64

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


class _MemoryRedis:
    """In-memory async Redis stub supporting desk & pipeline_status calls."""

    def __init__(self) -> None:
        self._store: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self._store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self._store[key] = value
        return True

    async def pttl(self, key: str) -> int:
        return 60_000 if key in self._store else -2

    async def delete(self, *keys: str) -> int:
        removed = 0
        for key in keys:
            if key in self._store:
                del self._store[key]
                removed += 1
        return removed

    async def lrange(self, key: str, start: int, end: int) -> list[str]:
        return []


_POPULATE_MINUTES_SQL = """
INSERT INTO bn.market_features_1m (
    time, symbol,
    price_open, price_high, price_low, price_close,
    volume, volume_usd, price_change_pct, volatility, amplitude_pct,
    buy_volume_usd, sell_volume_usd, delta_usd, cvd,
    trade_count, buy_sell_ratio, avg_trade_size_usd,
    oi, oi_usd, oi_delta, oi_change_pct, oi_volume_ratio,
    funding_rate, funding_trend,
    bid_depth_10, ask_depth_10, obi, spread_bps,
    bid_depth_10bps_usd, ask_depth_10bps_usd, obi_10bps, obi_10bps_status,
    long_liq_usd, short_liq_usd, liq_count, liq_imbalance,
    liquidation_intensity, liquidation_long_short_ratio,
    trade_status, book_status, oi_status, funding_status, liq_status,
    oi_time, funding_time, book_time,
    account_ls_ratio, top_account_ls_ratio,
    account_ls_status, top_account_ls_status,
    account_ls_time, top_account_ls_time,
    top_position_ls_ratio, top_position_ls_status, top_position_ls_time,
    mark_close, index_close, basis_mark_index_bps, basis_status,
    coverage, quality, age_seconds, source_flags,
    is_final, revision_count, data_source, funding_interval_hours
)
SELECT
    g.ts,
    s.sym,
    100.0 + (s.idx % 17),
    101.0 + (s.idx % 17),
    99.0 + (s.idx % 17),
    100.5 + (s.idx % 17) + (extract(epoch FROM g.ts - $2::timestamptz) / 86400.0),
    1000.0,
    100000.0 + s.idx * 100.0,
    0.05,
    0.01,
    2.0,
    55000.0,
    45000.0,
    10000.0,
    10000.0,
    50,
    1.22,
    2000.0,
    50000.0,
    5000000.0 + s.idx * 1000.0,
    100.0,
    0.2,
    50.0,
    0.0001,
    0.0,
    100000.0,
    100000.0,
    0.05,
    1.5,
    50000.0,
    50000.0,
    0.05,
    'VALID',
    CASE WHEN (s.idx % 32 = 0) THEN 2500.0 ELSE 0.0 END,
    CASE WHEN (s.idx % 32 = 1) THEN 3500.0 ELSE 0.0 END,
    CASE WHEN (s.idx % 32 IN (0, 1)) THEN 1 ELSE 0 END,
    0.0,
    0.0,
    1.0,
    'VALID',
    'VALID',
    'VALID',
    'VALID',
    CASE WHEN (s.idx % 32 IN (0, 1)) THEN 'OBSERVED' ELSE 'NONE_OBSERVED' END,
    g.ts,
    g.ts,
    g.ts,
    1.25,
    1.15,
    'VALID',
    'VALID',
    g.ts,
    g.ts,
    1.10,
    'VALID',
    g.ts,
    100.5 + (s.idx % 17),
    100.4 + (s.idx % 17),
    10.0,
    'VALID',
    1.0,
    1.0,
    0,
    31,
    TRUE,
    1,
    'live',
    8
FROM unnest($1::text[]) WITH ORDINALITY AS s(sym, idx)
CROSS JOIN generate_series(
    $2::timestamptz, $3::timestamptz, INTERVAL '1 minute'
) AS g(ts)
ON CONFLICT DO NOTHING
"""

_POPULATE_HOURLY_SQL = """
INSERT INTO bn.feature_hourly (
    hour, symbol, open, close, high, low,
    volume_usd, trade_volume_usd, delta_usd, oi_usd,
    funding_avg, funding_last, basis_avg, obi_10bps_avg,
    long_liq_usd, short_liq_usd, liq_count,
    account_ls_last, top_account_ls_last, top_position_ls_last,
    minutes, final_minutes, trade_minutes, oi_minutes,
    funding_minutes, basis_minutes, obi_minutes
)
SELECT
    h.hr,
    s.sym,
    100.0 + (s.idx % 17),
    100.5 + (s.idx % 17) + (extract(epoch FROM h.hr - $2::timestamptz) / 86400.0),
    101.0 + (s.idx % 17),
    99.0 + (s.idx % 17),
    6000000.0 + s.idx * 1000.0,
    6000000.0,
    600000.0,
    5000000.0 + s.idx * 1000.0,
    0.0001,
    0.0001,
    10.0,
    0.05,
    0.0,
    0.0,
    0,
    1.25,
    1.15,
    1.10,
    60,
    60,
    60,
    60,
    60,
    60,
    60
FROM unnest($1::text[]) WITH ORDINALITY AS s(sym, idx)
CROSS JOIN generate_series($2::timestamptz, $3::timestamptz, INTERVAL '1 hour') AS h(hr)
ON CONFLICT DO NOTHING
"""


async def test_bn_switch_512_coins_72h_load_timings():
    """Populate 512 coins x 72h in bn and verify all key queries beat 50% of timeout."""
    dsn = os.environ["TEST_DATABASE_URL"]
    mig = (SCRIPTS / "migrate_bn_switch.sql").read_text()

    end_time = datetime.now(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    ) - timedelta(hours=2)
    start_time = end_time - timedelta(hours=HOURS)
    now = end_time + timedelta(minutes=2)
    symbols = [f"LD{i:03d}-USDT-SWAP" for i in range(NUM_COINS)]

    conn = await asyncpg.connect(
        dsn,
        command_timeout=180,
        server_settings={"search_path": "bn,public"},
    )
    had_existing = False
    body_ok = False
    try:
        await conn.execute(mig)
        had_existing = bool(
            await conn.fetchval("SELECT EXISTS(SELECT 1 FROM bn.market_features_1m)")
        )

        # Populate 512 coins x 72h (4321 min/coin = 2.21M rows) in 64-coin batches
        t_pop = perf_counter()
        for offset in range(0, NUM_COINS, BATCH_COINS):
            batch = symbols[offset : offset + BATCH_COINS]
            await conn.execute(_POPULATE_MINUTES_SQL, batch, start_time, end_time)
        await conn.execute(
            _POPULATE_HOURLY_SQL,
            symbols,
            start_time,
            end_time - timedelta(hours=1),
        )

        # Seed realistic open & complete cycles, events, warnings & phases
        for i in range(10):
            cid = await conn.fetchval(
                "INSERT INTO bn.library_cycles ("
                "symbol, direction, kind, status, start_at, start_price, "
                "trigger_at, extreme_at, extreme_price, move_pct, sources"
                ") VALUES ("
                "$1,'up','fast','open',$2,100.0,$3,$4,135.0,0.35,ARRAY['detector']"
                ") RETURNING id",
                symbols[i],
                end_time - timedelta(hours=24),
                end_time - timedelta(hours=18),
                end_time - timedelta(hours=4),
            )
            await conn.execute(
                "INSERT INTO bn.cycle_type_events ("
                "symbol, cycle_id, kind, type, first_at, price_at, "
                "ref_high, ref_high_at, entry_bar_time"
                ") VALUES ($1,$2,'rise','s2_rocket',$3,120.0,135.0,$4,$3)",
                symbols[i],
                cid,
                end_time - timedelta(hours=12),
                end_time - timedelta(hours=4),
            )
        for i in range(10, 30):
            await conn.execute(
                "INSERT INTO bn.library_cycles ("
                "symbol, direction, kind, status, start_at, start_price, "
                "trigger_at, extreme_at, extreme_price, low_at, low_price, "
                "end_at, end_reason, move_pct, fall_pct, hours_up, hours_down, sources"
                ") VALUES ("
                "$1,'up','fast','complete',$2,100.0,$3,$4,140.0,$5,102.0,"
                "$5,'round_trip',0.40,27.1,10.0,14.0,ARRAY['detector']"
                ")",
                symbols[i],
                end_time - timedelta(hours=48),
                end_time - timedelta(hours=42),
                end_time - timedelta(hours=32),
                end_time - timedelta(hours=18),
            )

        # Refresh continuous aggregate bn.market_features_status_1h & update stats
        await conn.execute(
            "CALL public.refresh_continuous_aggregate("
            "'bn.market_features_status_1h', $1::timestamptz, $2::timestamptz)",
            start_time - timedelta(hours=1),
            end_time + timedelta(hours=1),
        )
        await conn.execute("ANALYZE bn.market_features_1m")
        await conn.execute("ANALYZE bn.feature_hourly")
        await conn.execute("ANALYZE bn.library_cycles")
        await conn.execute("ANALYZE bn.cycle_type_events")
        pop_elapsed = perf_counter() - t_pop

        timings: dict[str, float] = {}

        # 1. Desk slow snapshot (existing statement_timeout = 4.0s -> budget < 2.0s)
        redis = _MemoryRedis()
        t0 = perf_counter()
        slow = await _read_slow_snapshot(conn, redis, now, venue="binance")
        timings["desk_slow_snapshot_s"] = perf_counter() - t0
        assert len(slow.hourly_ctx) == NUM_COINS
        assert len(slow.open_cycles) == 10
        assert timings["desk_slow_snapshot_s"] < 2.0, timings

        # 2. Desk fast path (warm slow cache; timeout 4.0s -> budget < 2.0s)
        # First warm pipeline cache once so we measure the Desk fast path cleanly too.
        t0 = perf_counter()
        desk_cold = await read_desk(conn, redis, now, venue="binance")
        timings["desk_first_call_s"] = perf_counter() - t0
        assert desk_cold.header.contracts == NUM_COINS
        assert len(desk_cold.stars) == NUM_COINS

        t0 = perf_counter()
        desk_fast = await read_desk(conn, redis, now, venue="binance")
        timings["desk_fast_path_s"] = perf_counter() - t0
        assert len(desk_fast.stars) == NUM_COINS
        assert timings["desk_fast_path_s"] < 2.0, timings

        # 3. Rolling / Screener (1 coin x 24h x 5 windows; timeout 30s -> < 15.0s)
        settings = Settings()
        t0 = perf_counter()
        rolling_rows = await read_rolling(
            conn,
            symbols[0],
            end_time - timedelta(hours=23, minutes=59),
            end_time,
            (15, 60, 360, 1440, 4320),
            now,
            settings,
        )
        timings["rolling_24h_5win_s"] = perf_counter() - t0
        assert len(rolling_rows) == 1440
        assert timings["rolling_24h_5win_s"] < 15.0, timings

        # 4. Cross-section (all 512 coins across 15m..72h; timeout 30s -> < 15.0s)
        windows = (15, 60, 360, 1440, 4320)
        lower, points = read_bounds(end_time, windows)
        t0 = perf_counter()
        agg_rows = await conn.fetch(
            aggregate_query(windows), end_time, lower, settle_from(now)
        )
        pt_rows = await conn.fetch(POINT_QUERY, points)
        cs_results = cross_section(agg_rows, pt_rows, windows, end_time, now)
        timings["cross_section_512_s"] = perf_counter() - t0
        assert len(cs_results) == NUM_COINS
        assert timings["cross_section_512_s"] < 15.0, timings

        # 5. Cycle queries (open <2s/4s, stats <2.5s/5s, list <15s/30s)
        t0 = perf_counter()
        open_payload = await read_open_cycles(conn, now)
        timings["cycles_open_s"] = perf_counter() - t0
        assert open_payload["total"] == 10
        assert timings["cycles_open_s"] < 2.0, timings

        t0 = perf_counter()
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = '5s'")
            stats_raw = await conn.fetchval(STATS)
        timings["cycles_stats_s"] = perf_counter() - t0
        assert stats_raw is not None
        assert timings["cycles_stats_s"] < 2.5, timings

        t0 = perf_counter()
        listed = await list_cycles(conn, limit=50)
        timings["cycles_list_s"] = perf_counter() - t0
        assert listed["total"] == 20
        assert timings["cycles_list_s"] < 15.0, timings

        summary = ", ".join(f"{k}={v * 1000:.1f}ms" for k, v in timings.items())
        log.info("512-coin x 72h load test (populate=%.2fs): %s", pop_elapsed, summary)
        print(f"512-coin x 72h load test (populate={pop_elapsed:.2f}s): {summary}")
        body_ok = True
    finally:
        try:
            cleanup_start = start_time - timedelta(days=2)
            cleanup_end = end_time + timedelta(days=2)
            if not had_existing:
                await conn.execute(
                    "SELECT public.drop_chunks("
                    "'bn.market_features_1m', "
                    "older_than => $1::timestamptz, "
                    "newer_than => $2::timestamptz)",
                    cleanup_end,
                    cleanup_start,
                )
                await conn.execute(
                    "CALL public.refresh_continuous_aggregate("
                    "'bn.market_features_status_1h', $1::timestamptz, $2::timestamptz)",
                    cleanup_start,
                    cleanup_end,
                )
            else:
                await conn.execute(
                    "DELETE FROM bn.market_features_1m "
                    "WHERE symbol LIKE 'LD%-USDT-SWAP'"
                )
            await conn.execute(
                "DELETE FROM bn.feature_hourly WHERE symbol LIKE 'LD%-USDT-SWAP'"
            )
            await conn.execute(
                "DELETE FROM bn.cycle_type_events WHERE symbol LIKE 'LD%-USDT-SWAP'"
            )
            await conn.execute(
                "DELETE FROM bn.library_cycles WHERE symbol LIKE 'LD%-USDT-SWAP'"
            )
        except Exception:
            if body_ok:
                raise
            log.exception("Load test cleanup failed after test error")
        finally:
            await conn.close()

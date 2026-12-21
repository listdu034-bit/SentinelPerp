"""DB integration tests for Step S6 Binance archive history runner & hourly rollup."""

from __future__ import annotations

import os
from collections import namedtuple
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.binance import history as hist
from backend.binance.features import ALL_COLUMNS, LIVE_MINUTE_START, upsert_minute
from backend.binance.history import (
    compress_day_chunks,
    copy_archive_rows,
    decompress_day_chunks,
    ensure_compression_enabled,
    load_done_pairs,
    pause_compression_job,
    record_progress,
    resume_compression_job,
    run_history,
    upsert_archive_day_hours,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _sym(tag: str) -> str:
    return f"BNH{tag.upper()}{uuid4().hex[:6].upper()}-USDT-SWAP"


def _make_row(
    symbol: str,
    minute: datetime,
    *,
    close: float,
    data_source: str = "archive",
    long_liq: float | None = None,
    short_liq: float | None = None,
    liq_count: int | None = None,
) -> dict:
    row = {c: None for c in ALL_COLUMNS}
    row.update(
        {
            "time": minute,
            "symbol": symbol,
            "price_open": close - 1.0,
            "price_high": close + 1.0,
            "price_low": close - 2.0,
            "price_close": close,
            "volume": 10.0,
            "volume_usd": close * 10.0,
            "delta_usd": 100.0,
            "trade_count": 20,
            "trade_status": "VALID",
            "book_status": "NOT_COLLECTED" if data_source == "archive" else "VALID",
            "obi_10bps_status": (
                "NOT_COLLECTED" if data_source == "archive" else "VALID"
            ),
            "oi_status": "VALID",
            "oi_usd": 50_000.0,
            "funding_status": "VALID",
            "funding_rate": 0.0001,
            "basis_status": "VALID",
            "basis_mark_index_bps": 1.5,
            "liq_status": "NOT_COLLECTED" if data_source == "archive" else "OBSERVED",
            "long_liq_usd": long_liq,
            "short_liq_usd": short_liq,
            "liq_count": liq_count,
            "account_ls_status": "VALID",
            "account_ls_ratio": 1.2,
            "top_account_ls_status": "NOT_COLLECTED",
            "top_position_ls_status": "VALID",
            "top_position_ls_ratio": 1.3,
            "coverage": 1.0,
            "quality": 1.0,
            "age_seconds": 0,
            "source_flags": 31,
            "is_final": True,
            "revision_count": 0,
            "data_source": data_source,
            "funding_interval_hours": 8,
        }
    )
    return row


async def test_copy_archive_rows_guards_live_and_split_hour_and_compression_and_resume(
    monkeypatch, tmp_path
):
    disk_usage_nt = namedtuple("_DU", ["total", "used", "free"])
    monkeypatch.setattr(
        hist.shutil,
        "disk_usage",
        lambda _: disk_usage_nt(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    sym = _sym("HIST")
    old_day = date(2026, 11, 15)
    next_old_day = date(2026, 11, 16)
    split_day = date(2026, 12, 21)
    comp_job_id: int | None = None

    try:
        async with pool.acquire() as conn:
            await conn.execute((SCRIPTS / "migrate_bn_features.sql").read_text())
            await conn.execute((SCRIPTS / "migrate_bn_history.sql").read_text())
            now_ts = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)
            await conn.execute(
                "INSERT INTO public.bn_symbols ("
                "symbol, binance_symbol, display_name, status, exchange_status, "
                "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                "ratio_tier, tier_since, updated_at"
                ") VALUES ($1,$2,$3,'active','TRADING',$4,$5,$5,8,'fast',$5,$5)",
                sym,
                sym.replace("-USDT-SWAP", "USDT"),
                sym.split("-")[0],
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                now_ts,
            )

        # 1) Seed live rows at >= LIVE_MINUTE_START (08:42 and 09:05)
        t_arch_0 = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)
        t_arch_41 = datetime(2026, 12, 21, 8, 41, tzinfo=timezone.utc)
        t_live_42 = LIVE_MINUTE_START  # 2026-12-21 08:42 UTC
        t_live_0905 = datetime(2026, 12, 21, 9, 5, tzinfo=timezone.utc)
        await upsert_minute(
            pool,
            [
                _make_row(
                    sym,
                    t_live_42,
                    close=999.0,
                    data_source="live",
                    long_liq=500.0,
                    short_liq=200.0,
                    liq_count=3,
                ),
                _make_row(
                    sym,
                    t_live_0905,
                    close=1005.0,
                    data_source="live",
                    long_liq=100.0,
                    short_liq=50.0,
                    liq_count=1,
                ),
            ],
        )

        # 2) copy_archive_rows writes archive (< 08:42) and NEVER overwrites live 08:42
        arch_rows = [
            _make_row(sym, t_arch_0, close=100.0, data_source="archive"),
            _make_row(sym, t_arch_41, close=105.0, data_source="archive"),
            _make_row(sym, t_live_42, close=111.0, data_source="archive"),
        ]
        written1 = await copy_archive_rows(pool, arch_rows)
        assert written1 == 2

        live_row = await pool.fetchrow(
            "SELECT price_close, data_source, revision_count "
            "FROM bn.market_features_1m WHERE time=$1 AND symbol=$2",
            t_live_42,
            sym,
        )
        assert live_row["data_source"] == "live"
        assert live_row["price_close"] == pytest.approx(999.0)
        assert live_row["revision_count"] == 0

        # Rerun identical archive rows writes 0 changes & preserves revision_count=0
        written2 = await copy_archive_rows(pool, arch_rows)
        assert written2 == 0
        arch_rev0 = await pool.fetchval(
            "SELECT revision_count FROM bn.market_features_1m "
            "WHERE time=$1 AND symbol=$2",
            t_arch_0,
            sym,
        )
        assert arch_rev0 == 0

        # Mutated archive row updates and increments revision_count to 1
        written3 = await copy_archive_rows(
            pool, [_make_row(sym, t_arch_0, close=101.0, data_source="archive")]
        )
        assert written3 == 1
        assert (
            await pool.fetchval(
                "SELECT revision_count FROM bn.market_features_1m "
                "WHERE time=$1 AND symbol=$2",
                t_arch_0,
                sym,
            )
            == 1
        )

        # 3) upsert_archive_day_hours on split day 2026-12-21:
        #    hour 08:00 combines archive (08:00, 08:41) + live (08:42) with NULL liq,
        #    hour 09:00 is untouched, and second run writes 0 rows!
        h_res1 = await upsert_archive_day_hours(pool, split_day)
        assert h_res1["hours"] == 9
        assert h_res1["rows_written"] >= 1
        split_h = await pool.fetchrow(
            "SELECT open, close, minutes, long_liq_usd, short_liq_usd, liq_count "
            "FROM bn.feature_hourly WHERE hour=$1 AND symbol=$2",
            datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc),
            sym,
        )
        assert split_h is not None
        assert split_h["minutes"] == 3
        assert split_h["close"] == pytest.approx(999.0)
        assert split_h["long_liq_usd"] is None
        assert split_h["short_liq_usd"] is None
        assert split_h["liq_count"] is None
        assert (
            await pool.fetchrow(
                "SELECT 1 FROM bn.feature_hourly WHERE hour=$1 AND symbol=$2",
                datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc),
                sym,
            )
            is None
        )
        h_res2 = await upsert_archive_day_hours(pool, split_day)
        assert h_res2["rows_written"] == 0
        assert h_res2["rows_unchanged"] == h_res2["rows"]

        # 4) Compression pause/resume + decompress/compress chunk roundtrip
        t_old = datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc)
        assert (
            await copy_archive_rows(
                pool, [_make_row(sym, t_old, close=50.0, data_source="archive")]
            )
            == 1
        )
        comp_job_id = await pause_compression_job(pool)
        assert comp_job_id is not None
        assert (
            await pool.fetchval(
                "SELECT scheduled FROM timescaledb_information.jobs WHERE job_id=$1",
                comp_job_id,
            )
            is False
        )
        assert await compress_day_chunks(pool, old_day) >= 1
        is_comp = await pool.fetchval(
            "SELECT bool_and(is_compressed) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema='bn' AND hypertable_name='market_features_1m' "
            "AND range_start >= $1 AND range_end <= $2",
            datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc),
        )
        assert is_comp is True
        assert await decompress_day_chunks(pool, old_day) >= 1
        is_comp_after = await pool.fetchval(
            "SELECT bool_or(is_compressed) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema='bn' AND hypertable_name='market_features_1m' "
            "AND range_start >= $1 AND range_end <= $2",
            datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc),
        )
        assert is_comp_after is False
        await resume_compression_job(pool, comp_job_id)
        assert (
            await pool.fetchval(
                "SELECT scheduled FROM timescaledb_information.jobs WHERE job_id=$1",
                comp_job_id,
            )
            is True
        )

        # 5) bn.history_progress resume skips completed (symbol, day)
        await record_progress(
            pool,
            sym,
            old_day,
            "done",
            rows=1,
            source_files={"klines": "old.zip"},
        )
        assert await load_done_pairs(pool, old_day, next_old_day, symbols=[sym]) == {
            (sym, old_day)
        }

        called: list[tuple[str, date]] = []

        async def _fake_coin_day(meta, day):
            called.append((meta["symbol"], day))
            row = _make_row(
                meta["symbol"],
                datetime(day.year, day.month, day.day, 1, 0, tzinfo=timezone.utc),
                close=55.0,
                data_source="archive",
            )
            return await copy_archive_rows(pool, [row]), {"klines": f"{day}.zip"}

        run1 = await run_history(
            pool,
            phase="minutes",
            since=old_day,
            until=next_old_day,
            work_dir=tmp_path,
            symbols=[sym],
            workers=1,
            process_coin_day=_fake_coin_day,
        )
        assert called == [(sym, next_old_day)]
        assert run1["phase"] == "minutes"
        assert run1["errors"] == 0
        assert run1["rows_written"] == 1
        assert run1["hours_written"] == 0
        # Minutes phase must NOT write bn.feature_hourly for next_old_day!
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM bn.feature_hourly "
                "WHERE symbol = $1 AND hour >= $2 AND hour < $3",
                sym,
                datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc),
                datetime(2026, 11, 17, 0, 0, tzinfo=timezone.utc),
            )
            == 0
        )

        # Second run skips both completed days and never doubles!
        called.clear()
        run2 = await run_history(
            pool,
            phase="minutes",
            since=old_day,
            until=next_old_day,
            work_dir=tmp_path,
            symbols=[sym],
            workers=1,
            process_coin_day=_fake_coin_day,
        )
        assert called == []
        assert run2["rows_written"] == 0
        assert run2["hours_written"] == 0
    finally:
        async with pool.acquire() as conn:
            for d in (old_day, next_old_day, split_day):
                try:
                    await decompress_day_chunks(conn, d)
                except Exception:
                    pass
            await ensure_compression_enabled(conn)
            for tbl in (
                "bn.history_progress",
                "bn.feature_hourly",
                "bn.market_features_1m",
                "public.bn_symbols",
            ):
                await conn.execute(f"DELETE FROM {tbl} WHERE symbol = $1", sym)
        await pool.close()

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
from backend.binance.features import (
    ALL_COLUMNS,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
    upsert_minute,
)
from backend.binance.features_main import run_hourly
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
from backend.binance.history_publish import publish_history, verify_publish_readiness
from backend.features.hourly import upsert_hours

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


async def test_publish_history_and_bn_hourly_null_uncollected_liq():
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    sym = _sym("PUB")
    sym_new = _sym("NEW")
    sym_co = _sym("CO")
    sym_live = _sym("LV")
    sym_zero = _sym("ZR")
    sym_mix = _sym("MX")
    all_syms = [sym, sym_new, sym_co, sym_live, sym_zero, sym_mix]
    day1 = date(2026, 11, 18)
    day2 = date(2026, 11, 19)
    seeded_other_progress: list[tuple[str, date]] = []

    try:
        async with pool.acquire() as conn:
            await conn.execute((SCRIPTS / "migrate_bn_features.sql").read_text())
            await conn.execute((SCRIPTS / "migrate_bn_history.sql").read_text())
            # Ensure bn.market_features_status_1h continuous aggregate exists
            if (
                await conn.fetchval(
                    "SELECT to_regclass('bn.market_features_status_1h')"
                )
                is None
            ):
                switch_sql = (SCRIPTS / "migrate_bn_switch.sql").read_text()
                cagg_hdr = (
                    "CREATE MATERIALIZED VIEW IF NOT EXISTS "
                    "bn.market_features_status_1h"
                )
                cagg_sql = switch_sql.split(cagg_hdr, 1)[1]
                cagg_stmt = (
                    cagg_hdr + cagg_sql.split("WITH NO DATA;", 1)[0] + "WITH NO DATA;"
                )
                await conn.execute(cagg_stmt)

            now_ts = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
            for s, onboard in (
                (sym, datetime(2026, 1, 1, tzinfo=timezone.utc)),
                (sym_new, LIVE_HOURLY_START),
            ):
                await conn.execute(
                    "INSERT INTO public.bn_symbols ("
                    "symbol, binance_symbol, display_name, status, exchange_status, "
                    "onboard_at, first_seen_at, last_seen_at, funding_interval_hours, "
                    "ratio_tier, tier_since, updated_at"
                    ") VALUES ($1,$2,$3,'active','TRADING',$4,$5,$5,8,'fast',$5,$5)",
                    s,
                    s.replace("-USDT-SWAP", "USDT"),
                    s.split("-")[0],
                    onboard,
                    now_ts,
                )

            # Prepare any pre-existing active symbols in the shared test DB so
            # full-universe publish_history (without symbols=...) only sees sym@day2
            # as unready.
            other_active = [
                str(r["symbol"])
                for r in await conn.fetch(
                    "SELECT symbol FROM public.bn_symbols "
                    "WHERE status = 'active' AND symbol <> ALL($1::text[])",
                    [sym, sym_new],
                )
            ]
            if other_active:
                existing_prog = {
                    (str(r["symbol"]), r["day"])
                    for r in await conn.fetch(
                        "SELECT symbol, day FROM bn.history_progress "
                        "WHERE symbol = ANY($1::text[]) AND day = ANY($2::date[])",
                        other_active,
                        [day1, day2],
                    )
                }
                for other_sym in other_active:
                    for d in (day1, day2):
                        if (other_sym, d) not in existing_prog:
                            await record_progress(
                                conn,
                                other_sym,
                                d,
                                "done",
                                rows=0,
                                source_files={"klines": "k.zip"},
                            )
                            seeded_other_progress.append((other_sym, d))

        # 1) Seed archive minutes for sym across day1 and day2
        t1 = datetime(2026, 11, 18, 5, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 11, 19, 6, 0, tzinfo=timezone.utc)
        assert (
            await copy_archive_rows(
                pool,
                [
                    _make_row(sym, t1, close=120.0, data_source="archive"),
                    _make_row(sym, t2, close=130.0, data_source="archive"),
                ],
            )
            == 2
        )

        # Only day1 is done (with an explained missing Binance file); day2 is missing
        await record_progress(
            pool,
            sym,
            day1,
            "done",
            rows=1,
            source_files={"klines": "k.zip", "metrics": None},
        )
        readiness = await verify_publish_readiness(
            pool, since=day1, until=day2, symbols=[sym, sym_new]
        )
        assert readiness["ready"] is False
        assert readiness["unready_count"] == 1
        assert readiness["unready"][0]["symbol"] == sym
        assert readiness["unready"][0]["day"] == day2.isoformat()
        assert readiness["unready"][0]["state"] == "missing"
        assert readiness["not_listed_yet_count"] == 2
        assert readiness["missing_binance_files_count"] == 1
        assert readiness["missing_binance_files"][0]["dataset"] == "metrics"

        # symbols=... without dry_run is refused
        with pytest.raises(
            RuntimeError, match="--symbols is only allowed with --dry-run"
        ):
            await publish_history(
                pool, since=day1, until=day2, symbols=[sym, sym_new], dry_run=False
            )

        # Refuse publish on missing day2 -> RuntimeError, 0 hourly rows written
        with pytest.raises(RuntimeError, match="1 unready coin-days"):
            await publish_history(pool, since=day1, until=day2, dry_run=False)
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM bn.feature_hourly WHERE symbol = $1", sym
            )
            == 0
        )

        # Still refuses on error state
        await record_progress(pool, sym, day2, "error", error="bad zip")
        with pytest.raises(RuntimeError, match="error"):
            await publish_history(pool, since=day1, until=day2, dry_run=False)

        # Mark day2 done -> full atomic publish + cagg refresh + ANALYZE succeeds!
        await record_progress(
            pool, sym, day2, "done", rows=1, source_files={"klines": "k2.zip"}
        )
        pub1 = await publish_history(pool, since=day1, until=day2, dry_run=False)
        assert pub1["phase"] == "publish"
        assert pub1["ready"] is True
        assert pub1["hours"] == 48
        assert pub1["rows_written"] >= 2
        assert pub1["errors"] == 0
        assert pub1["hours_txn_seconds"] >= 0.0
        assert pub1["cagg_refresh_seconds"] >= 0.0
        assert pub1["analyze_seconds"] >= 0.0

        # Hourly rows exist with NULL liquidations
        h_rows = await pool.fetch(
            "SELECT hour, close, long_liq_usd, short_liq_usd, liq_count "
            "FROM bn.feature_hourly WHERE symbol = $1 ORDER BY hour",
            sym,
        )
        assert len(h_rows) == 2
        for hr in h_rows:
            assert hr["long_liq_usd"] is None
            assert hr["short_liq_usd"] is None
            assert hr["liq_count"] is None

        # Continuous aggregate bn.market_features_status_1h refreshed for [day1, day2]
        cagg_cnt = await pool.fetchval(
            "SELECT count(*) FROM bn.market_features_status_1h "
            "WHERE symbol = $1 AND bucket >= $2 AND bucket < $3",
            sym,
            datetime(2026, 11, 18, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc),
        )
        assert cagg_cnt == 2

        # ANALYZE updated stats on bn.feature_hourly
        last_analyze = await pool.fetchval(
            "SELECT last_analyze FROM pg_stat_user_tables "
            "WHERE schemaname = 'bn' AND relname = 'feature_hourly'"
        )
        assert last_analyze is not None

        # Idempotent rerun writes 0 rows
        pub2 = await publish_history(pool, since=day1, until=day2, dry_run=False)
        assert pub2["rows_written"] == 0
        assert pub2["rows_unchanged"] == pub2["rows"]

        # 2) Point 3(b): bn hourly rollup emits NULL liq on NOT_COLLECTED,
        #    and keeps real values/zeros on live OBSERVED / NONE_OBSERVED hours.
        h_start = datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)
        h_end = datetime(2026, 12, 21, 11, 0, tzinfo=timezone.utc)
        m0 = datetime(2026, 12, 21, 10, 5, tzinfo=timezone.utc)
        m1 = datetime(2026, 12, 21, 10, 6, tzinfo=timezone.utc)

        co_row = _make_row(sym_co, m0, close=200.0, data_source="live")
        co_row["liq_status"] = "NOT_COLLECTED"
        co_row["long_liq_usd"] = None
        co_row["short_liq_usd"] = None
        co_row["liq_count"] = None

        live_row = _make_row(
            sym_live,
            m0,
            close=300.0,
            data_source="live",
            long_liq=120.0,
            short_liq=30.0,
            liq_count=2,
        )

        zero_row = _make_row(
            sym_zero,
            m0,
            close=400.0,
            data_source="live",
            long_liq=0.0,
            short_liq=0.0,
            liq_count=0,
        )
        zero_row["liq_status"] = "NONE_OBSERVED"

        mix_nc = _make_row(sym_mix, m0, close=500.0, data_source="live")
        mix_nc["liq_status"] = "NOT_COLLECTED"
        mix_nc["long_liq_usd"] = None
        mix_nc["short_liq_usd"] = None
        mix_nc["liq_count"] = None
        mix_obs = _make_row(
            sym_mix,
            m1,
            close=505.0,
            data_source="live",
            long_liq=50.0,
            short_liq=10.0,
            liq_count=1,
        )

        await upsert_minute(pool, [co_row, live_row, zero_row, mix_nc, mix_obs])

        # Exercise via features_main.run_hourly (live bn -> null_uncollected_liq=True)
        res_h = await run_hourly(
            pool, datetime(2026, 12, 21, 11, 15, tzinfo=timezone.utc), hours=2
        )
        assert res_h is not None
        assert res_h["rows_written"] >= 4

        got = {
            r["symbol"]: r
            for r in await pool.fetch(
                "SELECT symbol, long_liq_usd, short_liq_usd, liq_count "
                "FROM bn.feature_hourly WHERE hour = $1 AND symbol = ANY($2::text[])",
                h_start,
                [sym_co, sym_live, sym_zero, sym_mix],
            )
        }
        assert got[sym_co]["long_liq_usd"] is None
        assert got[sym_co]["short_liq_usd"] is None
        assert got[sym_co]["liq_count"] is None

        assert got[sym_mix]["long_liq_usd"] is None
        assert got[sym_mix]["short_liq_usd"] is None
        assert got[sym_mix]["liq_count"] is None

        assert got[sym_live]["long_liq_usd"] == pytest.approx(120.0)
        assert got[sym_live]["short_liq_usd"] == pytest.approx(30.0)
        assert got[sym_live]["liq_count"] == 2

        assert got[sym_zero]["long_liq_usd"] == pytest.approx(0.0)
        assert got[sym_zero]["short_liq_usd"] == pytest.approx(0.0)
        assert got[sym_zero]["liq_count"] == 0

        # Direct upsert_hours(..., null_uncollected_liq=True) rerun writes 0 rows
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SET LOCAL search_path TO bn, public")
                rerun = await upsert_hours(
                    conn, h_start, h_end, null_uncollected_liq=True
                )
        assert rerun["rows_written"] == 0
    finally:
        async with pool.acquire() as conn:
            for d in (day1, day2):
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
                await conn.execute(
                    f"DELETE FROM {tbl} WHERE symbol = ANY($1::text[])", all_syms
                )
            for other_sym, d in seeded_other_progress:
                await conn.execute(
                    "DELETE FROM bn.history_progress WHERE symbol = $1 AND day = $2",
                    other_sym,
                    d,
                )
        await pool.close()

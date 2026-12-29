"""Schema, view parity, chunk exclusion, and startup guard tests for Step S8."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from backend.api.dependencies import TimeRange
from backend.api.routes.candles import build_candles_query
from backend.features.cross_section import WATERMARK_QUERY
from backend.storage.venue_guard import (
    BN_DERIVED_TABLES,
    BN_REQUIRED_RELATIONS,
    BN_VIEWS,
    PUBLIC_ALLOWED_TABLES,
    PUBLIC_UNUSED_ROLLUPS,
    verify_binance_venue_schema,
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
REQUIRES_DB = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


class _FakeConn:
    """Minimal asyncpg-like connection for unit-testing venue_guard."""

    def __init__(
        self,
        *,
        schemas: list[str] | None = None,
        resolved: dict[str, str | None] | None = None,
        cagg_count: int = 1,
        missing_public: set[str] | None = None,
        extra_public: set[str] | None = None,
    ):
        self._schemas = schemas if schemas is not None else ["bn", "public"]
        self._resolved = (
            resolved
            if resolved is not None
            else dict.fromkeys(BN_REQUIRED_RELATIONS, "bn")
        )
        self._cagg_count = cagg_count
        self._missing_public = missing_public or set()
        self._extra_public = extra_public or set()

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "current_schemas" in sql:
            return self._schemas
        if "_timescaledb_catalog.continuous_agg" in sql:
            return self._cagg_count
        raise AssertionError(f"Unexpected fetchval SQL: {sql}")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if "resolved_schema" in sql:
            return [
                {"name": name, "resolved_schema": self._resolved.get(name)}
                for name in args[0]
            ]
        if "AS present" in sql:
            return [
                {"name": name, "present": name not in self._missing_public}
                for name in args[0]
            ]
        if "c.relkind IN ('r', 'p', 'v', 'm')" in sql:
            base = (set(BN_REQUIRED_RELATIONS) | PUBLIC_ALLOWED_TABLES) - (
                self._missing_public
            )
            return [{"name": name} for name in sorted(base | self._extra_public)]
        raise AssertionError(f"Unexpected fetch SQL: {sql}")


# =========================================================================
# Pure unit tests (run locally & in CI)
# =========================================================================


def test_venue_guard_constants_disjoint_and_complete():
    assert len(BN_REQUIRED_RELATIONS) == len(set(BN_REQUIRED_RELATIONS))
    bn_set = set(BN_REQUIRED_RELATIONS)
    assert bn_set.isdisjoint(PUBLIC_ALLOWED_TABLES)
    assert bn_set.isdisjoint(PUBLIC_UNUSED_ROLLUPS)
    assert PUBLIC_ALLOWED_TABLES.isdisjoint(PUBLIC_UNUSED_ROLLUPS)
    assert len(BN_DERIVED_TABLES) == 36
    for required in (
        "market_features_1m",
        "feature_hourly",
        "market_features_status_1h",
        "candles",
        "candles_5m",
        "candles_1h",
        "candles_1d",
        "open_interest",
        "funding_rates",
        "liquidations",
        "long_short_ratios",
        "orderbook_snapshots",
        "mark_index_prices",
        "mark_index_candles",
        "trades",
        "library_cases",
        "library_case_minutes",
        "library_case_digests",
        "library_case_analyses",
        "library_cycles",
        "library_cycle_legacy_cases",
        "library_cycle_minutes",
        "library_reference_minutes",
        "library_cycle_matches",
        "library_cycle_analyses",
        "library_cycle_reviews",
        "library_cycle_review_claims",
        "library_cycle_reports",
        "library_cycle_reports_v4_archive",
        "shadow_bars15",
        "shadow_signal_events",
        "cycle_watch_squeeze",
        "cycle_watch_rocket",
        "cycle_type_events",
        "case_anchors",
        "case_signals",
        "quality_logs",
        "feed_episodes",
        "feature_invalidations",
        "feature_invalidations_recent",
        "basis_feature_invalidations",
        "liquidation_feature_invalidations",
        "feature_cvd_invalidations",
        "cvd_rollup_ready",
        "cvd_backfill_days",
        "cvd_backfill_progress",
        "mark_index_candle_revisions",
        "trade_repaired_minutes",
        "trade_notional_1m",
    ):
        assert required in bn_set


async def test_venue_guard_unit_checks():
    await verify_binance_venue_schema(_FakeConn())

    with pytest.raises(RuntimeError, match="search_path"):
        await verify_binance_venue_schema(_FakeConn(schemas=["public"]))

    bad_resolved = dict.fromkeys(BN_REQUIRED_RELATIONS, "bn")
    bad_resolved["candles"] = "public"
    bad_resolved["library_cases"] = None
    with pytest.raises(RuntimeError) as exc_info:
        await verify_binance_venue_schema(_FakeConn(resolved=bad_resolved))
    msg = str(exc_info.value)
    assert "candles->public" in msg
    assert "library_cases" in msg

    with pytest.raises(RuntimeError, match="market_features_status_1h"):
        await verify_binance_venue_schema(_FakeConn(cagg_count=0))

    with pytest.raises(RuntimeError, match="bn_symbols"):
        await verify_binance_venue_schema(_FakeConn(missing_public={"bn_symbols"}))

    with pytest.raises(RuntimeError, match="unlisted public relations.*rogue_okx"):
        await verify_binance_venue_schema(_FakeConn(extra_public={"rogue_okx"}))


def test_build_candles_query_okx_vs_binance_bounds():
    start = datetime(2026, 12, 19, 10, 2, tzinfo=timezone.utc)
    end = datetime(2026, 12, 19, 12, 5, tzinfo=timezone.utc)
    bounds = TimeRange(start_time=start, end_time=end)

    okx_sql, okx_args = build_candles_query("BTC-USDT-SWAP", "5m", bounds, venue="okx")
    assert "FROM candles_5m" in okx_sql
    assert okx_args == ["BTC-USDT-SWAP", start, end]

    bn_1m_sql, bn_1m_args = build_candles_query(
        "BTC-USDT-SWAP", "1m", bounds, venue="binance"
    )
    assert "FROM candles WHERE" in bn_1m_sql
    assert bn_1m_args == ["BTC-USDT-SWAP", start, end, "1m"]

    bn_5m_sql, bn_5m_args = build_candles_query(
        "BTC-USDT-SWAP", "5m", bounds, venue="binance"
    )
    assert "FROM candles WHERE" in bn_5m_sql
    assert "time_bucket(INTERVAL '5 minutes'" in bn_5m_sql
    assert "ORDER BY time DESC, exchange" in bn_5m_sql
    # ceil(10:02, 5m) = 10:05; ceil(12:05, 5m) = 12:05 (exact bucket boundary).
    assert bn_5m_args == [
        "BTC-USDT-SWAP",
        datetime(2026, 12, 19, 10, 5, tzinfo=timezone.utc),
        datetime(2026, 12, 19, 12, 5, tzinfo=timezone.utc),
    ]

    bn_1h_sql, bn_1h_args = build_candles_query(
        "BTC-USDT-SWAP", "1h", bounds, venue="binance"
    )
    assert "time_bucket(INTERVAL '1 hour'" in bn_1h_sql
    # ceil(10:02, 1h) = 11:00; ceil(12:05, 1h) = 13:00.
    assert bn_1h_args == [
        "BTC-USDT-SWAP",
        datetime(2026, 12, 19, 11, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 19, 13, 0, tzinfo=timezone.utc),
    ]


# =========================================================================
# DB integration tests (run in CI `full` with TEST_DATABASE_URL)
# =========================================================================


def _collect_scanned_chunks(plan_node: dict[str, Any]) -> set[str]:
    chunks: set[str] = set()
    rel = plan_node.get("Relation Name")
    if isinstance(rel, str) and rel.startswith("_hyper_"):
        chunks.add(rel)
    for child in plan_node.get("Plans", ()):
        chunks.update(_collect_scanned_chunks(child))
    return chunks


async def _explain_chunks(
    conn: asyncpg.Connection, sql: str, *args: Any
) -> tuple[set[str], list[dict[str, Any]]]:
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL plan_cache_mode = force_custom_plan")
        raw = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
    doc = json.loads(raw) if isinstance(raw, str) else raw
    return _collect_scanned_chunks(doc[0]["Plan"]), doc


async def _relation_columns(
    conn: asyncpg.Connection, schema: str, rel: str
) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS typ "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2 "
        "AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY a.attnum",
        schema,
        rel,
    )
    return [(str(r["attname"]), str(r["typ"])) for r in rows]


@REQUIRES_DB
async def test_bn_switch_migration_guard_parity_fks_sequences_and_rollback():
    dsn = os.environ["TEST_DATABASE_URL"]
    mig = (SCRIPTS / "migrate_bn_switch.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_switch.sql").read_text()
    conn = await asyncpg.connect(dsn)
    try:
        # 1. Idempotent migrate
        await conn.execute(mig)
        await conn.execute(mig)

        # 2. Startup guard fails on public search_path and passes on bn,public
        await conn.execute("SET search_path TO public")
        with pytest.raises(RuntimeError, match="search_path"):
            await verify_binance_venue_schema(conn)

        await conn.execute("SET search_path TO bn, public")
        await verify_binance_venue_schema(conn)

        # 3. bn.market_features_status_1h is a real TimescaleDB continuous aggregate
        cagg_row = await conn.fetchrow(
            "SELECT user_view_schema, user_view_name "
            "FROM _timescaledb_catalog.continuous_agg "
            "WHERE user_view_name = 'market_features_status_1h' "
            "AND user_view_schema = ("
            "  SELECT n.nspname FROM pg_class c "
            "  JOIN pg_namespace n ON n.oid = c.relnamespace "
            "  WHERE c.oid = 'market_features_status_1h'::regclass"
            ")"
        )
        assert cagg_row is not None
        assert cagg_row["user_view_schema"] == "bn"
        # Empty caggs return -infinity/4714 BC; cast to text to avoid asyncpg overflow.
        wm_text = await conn.fetchval(f"SELECT wm::text FROM ({WATERMARK_QUERY}) w")
        assert wm_text is not None and len(wm_text) > 0

        # 4. Every user table/view/mview in public is explicitly accounted for
        public_rels = {
            str(r["relname"])
            for r in await conn.fetch(
                "SELECT c.relname FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm') "
                "AND NOT EXISTS ("
                "  SELECT 1 FROM pg_depend d "
                "  WHERE d.objid = c.oid AND d.deptype = 'e'"
                ")"
            )
        }
        accounted = (
            set(BN_REQUIRED_RELATIONS) | PUBLIC_ALLOWED_TABLES | PUBLIC_UNUSED_ROLLUPS
        )
        unclassified = sorted(public_rels - accounted)
        assert not unclassified, f"Unclassified public relations: {unclassified}"

        # 5. Exact column name, order, and type parity for every bn.* view
        for view in BN_VIEWS:
            pub_cols = await _relation_columns(conn, "public", view)
            bn_cols = await _relation_columns(conn, "bn", view)
            assert bn_cols == pub_cols, (
                f"Column mismatch for {view}: bn={bn_cols} vs public={pub_cols}"
            )

        # 6. Minute-snapshot tables inherit bn.market_features_1m columns
        bn_mf_cols = [
            name
            for name, _ in await _relation_columns(conn, "bn", "market_features_1m")
        ]
        assert "data_source" in bn_mf_cols
        assert "funding_interval_hours" in bn_mf_cols
        for snap_tbl in (
            "library_case_minutes",
            "library_cycle_minutes",
            "library_reference_minutes",
        ):
            snap_cols = {
                name for name, _ in await _relation_columns(conn, "bn", snap_tbl)
            }
            assert set(bn_mf_cols).issubset(snap_cols), snap_tbl

        # 7. Every sequence referenced by any bn table default/identity lives in bn
        bn_seq_rows = await conn.fetch(
            "WITH bn_seqs AS ("
            "  SELECT tbl.relname AS table_name, att.attname AS column_name, "
            "         seq_ns.nspname AS seq_schema, seq.relname AS seq_name "
            "  FROM pg_attrdef ad "
            "  JOIN pg_class tbl ON tbl.oid = ad.adrelid "
            "  JOIN pg_namespace tbl_ns ON tbl_ns.oid = tbl.relnamespace "
            "  JOIN pg_attribute att "
            "    ON att.attrelid = ad.adrelid AND att.attnum = ad.adnum "
            "  JOIN pg_depend dep "
            "    ON dep.classid = 'pg_attrdef'::regclass "
            "   AND dep.objid = ad.oid "
            "   AND dep.refclassid = 'pg_class'::regclass "
            "  JOIN pg_class seq "
            "    ON seq.oid = dep.refobjid AND seq.relkind = 'S' "
            "  JOIN pg_namespace seq_ns ON seq_ns.oid = seq.relnamespace "
            "  WHERE tbl_ns.nspname = 'bn' "
            "  UNION ALL "
            "  SELECT tbl.relname AS table_name, att.attname AS column_name, "
            "         seq_ns.nspname AS seq_schema, seq.relname AS seq_name "
            "  FROM pg_class tbl "
            "  JOIN pg_namespace tbl_ns ON tbl_ns.oid = tbl.relnamespace "
            "  JOIN pg_attribute att "
            "    ON att.attrelid = tbl.oid AND att.attidentity <> '' "
            "  JOIN pg_depend dep "
            "    ON dep.refclassid = 'pg_class'::regclass "
            "   AND dep.refobjid = tbl.oid "
            "   AND dep.refobjsubid = att.attnum "
            "   AND dep.classid = 'pg_class'::regclass "
            "  JOIN pg_class seq "
            "    ON seq.oid = dep.objid AND seq.relkind = 'S' "
            "  JOIN pg_namespace seq_ns ON seq_ns.oid = seq.relnamespace "
            "  WHERE tbl_ns.nspname = 'bn'"
            ") SELECT * FROM bn_seqs"
        )
        assert len(bn_seq_rows) > 0
        assert {
            "cycle_type_events",
            "case_anchors",
            "case_signals",
            "library_cycles",
            "library_cycle_legacy_cases",
        } <= {r["table_name"] for r in bn_seq_rows}
        non_bn_seqs = [dict(r) for r in bn_seq_rows if r["seq_schema"] != "bn"]
        assert not non_bn_seqs, (
            f"bn defaults referencing non-bn sequences: {non_bn_seqs}"
        )

        # Verify inserting into bn derived tables never touches public and
        # intra-bn FKs cascade cleanly inside bn.
        now_ts = datetime.now(timezone.utc)
        bn_cid = await conn.fetchval(
            "INSERT INTO library_cycles ("
            "symbol, direction, kind, status, start_at, start_price, "
            "trigger_at, extreme_at, extreme_price, evaluated_at, sources"
            ") VALUES ("
            "'GUARDTST-USDT-SWAP', 'up', 'multi', 'open', $1, 1.0, "
            "$1, $1, 1.2, $1, ARRAY['detector']"
            ") RETURNING id",
            now_ts,
        )
        assert bn_cid is not None
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM public.library_cycles "
                "WHERE symbol = 'GUARDTST-USDT-SWAP'"
            )
            == 0
        )
        await conn.execute(
            "INSERT INTO library_cycle_analyses (cycle_id, model, status) "
            "VALUES ($1, 'deepseek-v4-pro', 'pending')",
            bn_cid,
        )
        await conn.execute("DELETE FROM library_cycles WHERE id = $1", bn_cid)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM bn.library_cycle_analyses WHERE cycle_id = $1",
                bn_cid,
            )
            == 0
        )

        test_day = datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc)
        await conn.execute(
            "INSERT INTO cvd_backfill_days (day, completed) VALUES ($1, FALSE)",
            test_day,
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM public.cvd_backfill_days WHERE day = $1",
                test_day,
            )
            == 0
        )
        await conn.execute(
            "INSERT INTO cvd_backfill_progress (day, symbol, next_time) "
            "VALUES ($1, $2, $1)",
            test_day,
            "GUARDTST-USDT-SWAP",
        )
        await conn.execute("DELETE FROM cvd_backfill_days WHERE day = $1", test_day)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM bn.cvd_backfill_progress "
                "WHERE day = $1 AND symbol = $2",
                test_day,
                "GUARDTST-USDT-SWAP",
            )
            == 0
        )

        # 8. Every FK in bn points strictly to bn (zero FKs pointing to public)
        bad_fks = await conn.fetch(
            "SELECT c.relname AS tbl, con.conname, rn.nspname AS ref_schema, "
            "rc.relname AS ref_tbl "
            "FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_class rc ON rc.oid = con.confrelid "
            "JOIN pg_namespace rn ON rn.oid = rc.relnamespace "
            "WHERE n.nspname = 'bn' AND con.contype = 'f' AND rn.nspname <> 'bn'"
        )
        assert not bad_fks, f"bn FKs referencing non-bn schema: {bad_fks}"

        # Every derived table in bn has the same FK count as its public counterpart
        for tbl in BN_DERIVED_TABLES:
            pub_fk_count = await conn.fetchval(
                "SELECT count(*) FROM pg_constraint con "
                "JOIN pg_class c ON c.oid = con.conrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'public' AND c.relname = $1 AND con.contype = 'f'",
                tbl,
            )
            bn_fk_count = await conn.fetchval(
                "SELECT count(*) FROM pg_constraint con "
                "JOIN pg_class c ON c.oid = con.conrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'bn' AND c.relname = $1 AND con.contype = 'f'",
                tbl,
            )
            assert bn_fk_count == pub_fk_count, (
                f"FK count mismatch on {tbl}: bn={bn_fk_count} vs public={pub_fk_count}"
            )

        # 9. Hypertables & retention policies on bn derived hypertables
        expected_ht = {
            "quality_logs": (timedelta(days=1), timedelta(days=7)),
            "feed_episodes": (timedelta(days=30), timedelta(days=180)),
            "mark_index_candle_revisions": (timedelta(days=1), timedelta(days=7)),
            "trade_repaired_minutes": (timedelta(days=1), timedelta(days=7)),
            "trade_notional_1m": (timedelta(days=1), timedelta(days=7)),
        }
        for ht_name, (exp_chunk, exp_ret) in expected_ht.items():
            chunk_iv = await conn.fetchval(
                "SELECT time_interval FROM timescaledb_information.dimensions "
                "WHERE hypertable_schema = 'bn' AND hypertable_name = $1",
                ht_name,
            )
            assert chunk_iv == exp_chunk, (ht_name, chunk_iv, exp_chunk)
            ret_iv = await conn.fetchval(
                "SELECT (config->>'drop_after')::interval "
                "FROM timescaledb_information.jobs "
                "WHERE hypertable_schema = 'bn' AND hypertable_name = $1 "
                "AND proc_name = 'policy_retention'",
                ht_name,
            )
            assert ret_iv == exp_ret, (ht_name, ret_iv, exp_ret)

        # 10. Guard rejects public fallback when a required bn view is dropped
        await conn.execute("DROP VIEW bn.trades")
        with pytest.raises(RuntimeError, match="trades->public"):
            await verify_binance_venue_schema(conn)
        await conn.execute(mig)
        await verify_binance_venue_schema(conn)

        # 11. Safe idempotent rollback keeps bn.market_features_1m & bn.feature_hourly
        await conn.execute(rb)
        await conn.execute(rb)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_1m')")
            is not None
        )
        assert (
            await conn.fetchval("SELECT to_regclass('bn.feature_hourly')") is not None
        )
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_status_1h')")
            is None
        )
        assert await conn.fetchval("SELECT to_regclass('bn.candles')") is None
        assert await conn.fetchval("SELECT to_regclass('bn.quality_logs')") is None
        assert await conn.fetchval("SELECT to_regclass('bn.library_cycles')") is None
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'bn'"
            )
            == 1
        )
        with pytest.raises(RuntimeError):
            await verify_binance_venue_schema(conn)

        # Remigrate cleanly and re-verify
        await conn.execute(mig)
        await verify_binance_venue_schema(conn)
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(mig)
        await conn.execute(
            "DELETE FROM bn.library_cycles WHERE symbol = 'GUARDTST-USDT-SWAP'"
        )
        await conn.execute(
            "DELETE FROM bn.cvd_backfill_days WHERE day = $1",
            datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc),
        )
        await conn.close()


@REQUIRES_DB
async def test_bn_switch_views_data_and_chunk_exclusion():
    dsn = os.environ["TEST_DATABASE_URL"]
    mig = (SCRIPTS / "migrate_bn_switch.sql").read_text()
    sym = "EXPLAINCHK-USDT-SWAP"
    # Anchor 3 distinct UTC days within recent retention window (relative to today).
    day3 = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    day2 = day3 - timedelta(days=1)
    day1 = day3 - timedelta(days=2)
    days = (day1, day2, day3)

    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(mig)
        await conn.execute("SET search_path TO bn, public")

        # Populate 3 distinct daily chunks for every underlying bn_* hypertable
        for idx, d in enumerate(days):
            for minute_off in range(0, 60, 5):
                ts = d + timedelta(hours=10, minutes=minute_off)
                rcpt = ts + timedelta(seconds=1)
                ev = ts + timedelta(seconds=30)
                base_px = Decimal("100") + Decimal(idx * 10 + minute_off)
                await conn.execute(
                    "INSERT INTO public.bn_kline_1m ("
                    "time, symbol, open, high, low, close, volume, quote_volume, "
                    "trade_count, taker_buy_volume, taker_buy_quote_volume, source, "
                    "receipt_timestamp"
                    ") VALUES ($1,$2,$3,$4,$5,$6,10,1000,5,6,600,'ws',$7) "
                    "ON CONFLICT DO NOTHING",
                    ts,
                    sym,
                    base_px,
                    base_px + Decimal("2"),
                    base_px - Decimal("1"),
                    base_px + Decimal("1"),
                    rcpt,
                )
                await conn.execute(
                    "INSERT INTO public.bn_open_interest ("
                    "time, symbol, open_interest, event_time, receipt_timestamp"
                    ") VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
                    ts,
                    sym,
                    Decimal("5000") + Decimal(idx * 100),
                    ev,
                    rcpt,
                )
                await conn.execute(
                    "INSERT INTO public.bn_mark_1m ("
                    "time, symbol, mark_price, index_price, funding_rate_est, "
                    "next_funding_time, event_time, receipt_timestamp"
                    ") VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
                    ts,
                    sym,
                    base_px + Decimal("0.5"),
                    base_px,
                    Decimal("0.0001"),
                    d + timedelta(hours=16),
                    ev,
                    rcpt,
                )
                await conn.execute(
                    "INSERT INTO public.bn_liquidations ("
                    "time, symbol, side, quantity, price, receipt_timestamp"
                    ") VALUES ($1,$2,'buy',2.5,$3,$4) ON CONFLICT DO NOTHING",
                    ts,
                    sym,
                    base_px,
                    rcpt,
                )
                for metric in ("global_account", "top_position"):
                    await conn.execute(
                        "INSERT INTO public.bn_ratios_5m ("
                        "time, symbol, metric, ratio, long_share, short_share, "
                        "receipt_timestamp"
                        ") VALUES ($1,$2,$3,1.5,0.6,0.4,$4) ON CONFLICT DO NOTHING",
                        ts,
                        sym,
                        metric,
                        rcpt,
                    )
                await conn.execute(
                    "INSERT INTO public.bn_book_1m ("
                    "time, symbol, event_time, receipt_timestamp, mid, "
                    "bid_qty_px_5bps, bid_qty_px_10bps, bid_qty_px_25bps, "
                    "ask_qty_px_5bps, ask_qty_px_10bps, ask_qty_px_25bps, "
                    "bid_covered_bps, ask_covered_bps, bid_exhausted, ask_exhausted, "
                    "depth_source, requested_levels, bids, asks"
                    ") VALUES ("
                    "$1,$2,$3,$4,$5,100,200,400,110,210,410,25,25,false,false,"
                    "'rest_depth',50,'[]'::jsonb,'[]'::jsonb"
                    ") ON CONFLICT DO NOTHING",
                    ts,
                    sym,
                    ev,
                    rcpt,
                    base_px,
                )

        # Verify each raw hypertable actually spans >= 3 chunks before EXPLAIN
        for raw_tbl in (
            "bn_kline_1m",
            "bn_open_interest",
            "bn_mark_1m",
            "bn_liquidations",
            "bn_ratios_5m",
            "bn_book_1m",
        ):
            total_chunks = await conn.fetchval(
                "SELECT count(*) FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'public' AND hypertable_name = $1",
                raw_tbl,
            )
            assert total_chunks >= 3, (raw_tbl, total_chunks)

        # Semantic spot checks on views
        c_row = await conn.fetchrow(
            "SELECT * FROM candles WHERE symbol = $1 ORDER BY time DESC LIMIT 1", sym
        )
        assert c_row["exchange"] == "BINANCE" and c_row["interval"] == "1m"

        ls_metrics = {
            r["metric"]
            for r in await conn.fetch(
                "SELECT DISTINCT metric FROM long_short_ratios WHERE symbol = $1", sym
            )
        }
        assert ls_metrics == {"all_accounts", "top_positions"}

        liq_row = await conn.fetchrow(
            "SELECT * FROM liquidations WHERE symbol = $1 LIMIT 1", sym
        )
        assert liq_row["exchange"] == "BINANCE"
        assert liq_row["liquidation_id"]

        mic_sources = {
            r["source"]
            for r in await conn.fetch(
                "SELECT DISTINCT source FROM mark_index_candles WHERE symbol = $1", sym
            )
        }
        assert mic_sources == {"mark", "index"}

        assert await conn.fetchval("SELECT count(*) FROM trades") == 0

        # Window strictly inside Day 2
        w_start = day2 + timedelta(hours=10)
        w_end = day2 + timedelta(hours=11)

        async def _chunk_ranges(raw_tbl: str) -> dict[str, tuple[datetime, datetime]]:
            chunk_rows = await conn.fetch(
                "SELECT chunk_name, range_start, range_end "
                "FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'public' AND hypertable_name = $1",
                raw_tbl,
            )
            return {
                str(r["chunk_name"]): (r["range_start"], r["range_end"])
                for r in chunk_rows
            }

        # 1. bn.candles 1m + candles.py 5m/1h/1d chunk exclusion & result parity
        kline_chunks = await _chunk_ranges("bn_kline_1m")
        kline_total = len(kline_chunks)
        for interval in ("1m", "5m", "1h", "1d"):
            bounds = TimeRange(
                start_time=day2 if interval == "1d" else w_start,
                end_time=day3 if interval == "1d" else w_end,
            )
            sql, args = build_candles_query(sym, interval, bounds, venue="binance")
            chunks, _ = await _explain_chunks(conn, sql, *args)
            assert 1 <= len(chunks) < kline_total, (interval, chunks, kline_total)
            out_of_window = [
                c
                for c in chunks
                if kline_chunks[c][1] <= bounds.start
                or kline_chunks[c][0] >= bounds.end
            ]
            assert not out_of_window, (interval, out_of_window, kline_chunks)
            rows = await conn.fetch(sql, *args)
            assert len(rows) >= 1
            assert all(r["exchange"] == "BINANCE" for r in rows)
            assert all(r["interval"] == interval for r in rows)

            # Verify exact result parity against bn.candles_{5m,1h,1d} views
            if interval != "1m":
                view_rows = await conn.fetch(
                    f"SELECT *, '{interval}' AS interval FROM candles_{interval} "
                    "WHERE symbol = $1 AND time >= $2 AND time < $3 "
                    "ORDER BY time DESC, exchange",
                    sym,
                    bounds.start,
                    bounds.end,
                )
                assert [dict(r) for r in rows] == [dict(r) for r in view_rows]

        # 2. status.py:137-141 market_snapshot chunk exclusion (open-ended >= day3)
        status_sql = (
            "WITH changes AS (SELECT symbol, "
            "100 * (last(close,time) / NULLIF(first(open,time),0) - 1) "
            "AS change_percent, last(close,time) AS last_price, "
            "sum(volume) AS volume_24h "
            "FROM candles WHERE interval='1m' AND time >= $1 "
            "GROUP BY symbol HAVING first(open,time) > 0) "
            "SELECT * FROM changes"
        )
        status_chunks, _ = await _explain_chunks(conn, status_sql, day3)
        assert 1 <= len(status_chunks) < kline_total, (status_chunks, kline_total)
        before_day3 = [c for c in status_chunks if kline_chunks[c][1] <= day3]
        assert not before_day3, (before_day3, kline_chunks)

        # 3. Remaining raw views chunk exclusion (bounded inside Day 2)
        for view_name, raw_tbl in (
            ("open_interest", "bn_open_interest"),
            ("funding_rates", "bn_mark_1m"),
            ("liquidations", "bn_liquidations"),
            ("long_short_ratios", "bn_ratios_5m"),
            ("orderbook_snapshots", "bn_book_1m"),
            ("mark_index_prices", "bn_mark_1m"),
            ("mark_index_candles", "bn_mark_1m"),
        ):
            raw_chunks = await _chunk_ranges(raw_tbl)
            total_c = len(raw_chunks)
            chunks, _ = await _explain_chunks(
                conn,
                f"SELECT * FROM {view_name} "
                "WHERE symbol = $1 AND time >= $2 AND time < $3",
                sym,
                w_start,
                w_end,
            )
            assert 1 <= len(chunks) < total_c, (view_name, chunks, total_c)
            out_of_window = [
                c
                for c in chunks
                if raw_chunks[c][1] <= w_start or raw_chunks[c][0] >= w_end
            ]
            assert not out_of_window, (view_name, out_of_window, raw_chunks)
    finally:
        await conn.execute("SET search_path TO public")
        for raw_tbl in (
            "bn_kline_1m",
            "bn_open_interest",
            "bn_mark_1m",
            "bn_liquidations",
            "bn_ratios_5m",
            "bn_book_1m",
        ):
            await conn.execute(f"DELETE FROM public.{raw_tbl} WHERE symbol = $1", sym)
        await conn.close()

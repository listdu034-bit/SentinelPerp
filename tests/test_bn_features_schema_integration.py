"""DB integration tests for Step S5 Binance features schema in `bn`."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import asyncpg
import pytest

from backend.binance.features import (
    EXTRA_COLUMNS,
    SPOT_EXTRA_COLUMNS,
    verify_bn_schema,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


async def test_bn_features_schema_migration_policies_and_safe_rollback():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    mig = (SCRIPTS / "migrate_bn_features.sql").read_text()
    rb = (SCRIPTS / "rollback_bn_features.sql").read_text()
    mig_switch = (SCRIPTS / "migrate_bn_switch.sql").read_text()
    rb_switch = (SCRIPTS / "rollback_bn_switch.sql").read_text()
    spot_feat_mig = (SCRIPTS / "migrate_bn_spot_features.sql").read_text()
    try:
        # Remove S8 switch objects first so S5-only invariants & S5 rollback run cleanly
        await conn.execute(rb_switch)
        # Idempotent migrate
        await conn.execute(mig)
        await conn.execute(mig)
        await conn.execute(spot_feat_mig)
        await conn.execute(spot_feat_mig)
        await verify_bn_schema(conn)

        # All columns copied from public.market_features_1m + the 2 extra nullable cols
        pub_m_cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'market_features_1m'"
            )
        }
        bn_m_cols = {
            r["column_name"]: r
            for r in await conn.fetch(
                "SELECT column_name, data_type, is_nullable, column_default "
                "FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'market_features_1m'"
            )
        }
        assert set(bn_m_cols) == pub_m_cols | set(EXTRA_COLUMNS)
        assert not (pub_m_cols & set(SPOT_EXTRA_COLUMNS))
        assert "okx_account_ls_ratio" not in bn_m_cols
        assert "okx_top_position_ls_ratio" not in bn_m_cols
        assert bn_m_cols["data_source"]["is_nullable"] == "YES"
        assert bn_m_cols["data_source"]["data_type"] == "text"
        assert "'live'" in (bn_m_cols["data_source"]["column_default"] or "")
        assert bn_m_cols["funding_interval_hours"]["is_nullable"] == "YES"
        assert bn_m_cols["funding_interval_hours"]["data_type"] == "integer"
        assert bn_m_cols["funding_interval_hours"]["column_default"] is None

        # All columns copied from public.feature_hourly
        pub_h_cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'feature_hourly'"
            )
        }
        bn_h_cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'bn' AND table_name = 'feature_hourly'"
            )
        }
        assert bn_h_cols == pub_h_cols

        # Primary keys and secondary indexes copied via LIKE ... INCLUDING ...
        for tbl in ("market_features_1m", "feature_hourly"):
            pub_pk = await conn.fetchval(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                f"WHERE conrelid = 'public.{tbl}'::regclass AND contype = 'p'"
            )
            bn_pk = await conn.fetchval(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                f"WHERE conrelid = 'bn.{tbl}'::regclass AND contype = 'p'"
            )
            assert bn_pk is not None and bn_pk == pub_pk
            bn_idx_count = await conn.fetchval(
                "SELECT count(*) FROM pg_indexes "
                "WHERE schemaname = 'bn' AND tablename = $1",
                tbl,
            )
            assert bn_idx_count >= 2

        # Partial index for late REST klines on public.bn_kline_1m
        idx_def = await conn.fetchval(
            "SELECT indexdef FROM pg_indexes "
            "WHERE schemaname = 'public' "
            "AND tablename = 'bn_kline_1m' "
            "AND indexname = 'idx_bn_kline_1m_rest_receipt'"
        )
        assert idx_def is not None
        assert "receipt_timestamp" in idx_def
        assert "source = 'rest'" in idx_def

        # No user triggers (other than TimescaleDB's ts_insert_blocker) or caggs in bn
        user_triggers = await conn.fetchval(
            "SELECT count(*) FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'bn' AND NOT t.tgisinternal "
            "AND t.tgname <> 'ts_insert_blocker'"
        )
        assert user_triggers == 0
        bn_caggs = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.continuous_aggregates "
            "WHERE hypertable_schema = 'bn'"
        )
        assert bn_caggs == 0

        # Hypertable (1d chunks), 180d retention, 7d compression (segmentby='symbol')
        hypertables = {
            r["hypertable_name"]
            for r in await conn.fetch(
                "SELECT hypertable_name FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema = 'bn'"
            )
        }
        assert hypertables == {"market_features_1m", "market_features_5m"}
        chunk_interval = await conn.fetchval(
            "SELECT time_interval FROM timescaledb_information.dimensions "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_1m'"
        )
        assert chunk_interval == timedelta(days=1)

        retention = await conn.fetchval(
            "SELECT (config->>'drop_after')::interval "
            "FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_1m' "
            "AND proc_name = 'policy_retention'"
        )
        assert retention == timedelta(days=180)

        compression = await conn.fetchval(
            "SELECT (config->>'compress_after')::interval "
            "FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = 'bn' "
            "AND hypertable_name = 'market_features_1m' "
            "AND proc_name = 'policy_compression'"
        )
        assert compression == timedelta(days=7)

        segmentby = [
            r["attname"]
            for r in await conn.fetch(
                "SELECT attname FROM timescaledb_information.compression_settings "
                "WHERE hypertable_schema = 'bn' "
                "AND hypertable_name = 'market_features_1m' "
                "AND segmentby_column_index IS NOT NULL "
                "ORDER BY segmentby_column_index"
            )
        ]
        assert segmentby == ["symbol"]

        # No retention or Timescale jobs on bn.feature_hourly (permanent)
        hourly_jobs = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = 'bn' AND hypertable_name = 'feature_hourly'"
        )
        assert hourly_jobs == 0

        # Safe rollback preserves schema bn when another table exists inside it
        await conn.execute("CREATE TABLE bn.keep_me (id INT PRIMARY KEY)")
        await conn.execute(rb)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_1m')") is None
        )
        assert await conn.fetchval("SELECT to_regclass('bn.feature_hourly')") is None
        assert (
            await conn.fetchval(
                "SELECT to_regclass('public.idx_bn_kline_1m_rest_receipt')"
            )
            is None
        )
        assert await conn.fetchval("SELECT to_regclass('bn.keep_me')") is not None
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'bn'"
            )
            == 1
        )
        with pytest.raises(RuntimeError):
            await verify_bn_schema(conn)

        # Full rollback drops schema bn when empty (and is idempotent)
        await conn.execute("DROP TABLE bn.keep_me")
        hist_rb = SCRIPTS / "rollback_bn_history.sql"
        if hist_rb.exists():
            await conn.execute(hist_rb.read_text())
        shadow_r3_rb = SCRIPTS / "rollback_shadow_r3_premium_flip.sql"
        if shadow_r3_rb.exists():
            await conn.execute(shadow_r3_rb.read_text())
        shadow_rb = SCRIPTS / "rollback_shadow_signals.sql"
        if shadow_rb.exists():
            await conn.execute(shadow_rb.read_text())
        bal_rb = SCRIPTS / "rollback_account_balance_snapshots.sql"
        if bal_rb.exists():
            await conn.execute(bal_rb.read_text())
        f5m_rb = SCRIPTS / "rollback_bn_features_5m.sql"
        if f5m_rb.exists():
            await conn.execute(f5m_rb.read_text())
        short_v8_rb = SCRIPTS / "rollback_short_v8.sql"
        if short_v8_rb.exists():
            await conn.execute(short_v8_rb.read_text())
        picks_rb = SCRIPTS / "rollback_live_picks.sql"
        if picks_rb.exists():
            await conn.execute(picks_rb.read_text())
        await conn.execute(rb)
        await conn.execute(rb)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'bn'"
            )
            == 0
        )
        with pytest.raises(RuntimeError):
            await verify_bn_schema(conn)

        # Clean remigrate restores all objects and passes verify_bn_schema
        await conn.execute(mig)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.market_features_1m')")
            is not None
        )
        assert (
            await conn.fetchval("SELECT to_regclass('bn.feature_hourly')") is not None
        )
        assert (
            await conn.fetchval(
                "SELECT to_regclass('public.idx_bn_kline_1m_rest_receipt')"
            )
            is not None
        )
        await verify_bn_schema(conn)
    finally:
        await conn.execute("DROP TABLE IF EXISTS bn.keep_me")
        await conn.execute(mig)
        await conn.execute(mig_switch)
        hist_mig = SCRIPTS / "migrate_bn_history.sql"
        if hist_mig.exists():
            await conn.execute(hist_mig.read_text())
        shadow_mig = SCRIPTS / "migrate_shadow_signals.sql"
        if shadow_mig.exists():
            await conn.execute(shadow_mig.read_text())
        top_acc_mig = SCRIPTS / "migrate_bn_top_account_ratio.sql"
        if top_acc_mig.exists():
            await conn.execute(top_acc_mig.read_text())
        f5m_mig = SCRIPTS / "migrate_bn_features_5m.sql"
        if f5m_mig.exists():
            await conn.execute(f5m_mig.read_text())
        f5m_v2_mig = SCRIPTS / "migrate_bn_features_5m_v2.sql"
        if f5m_v2_mig.exists():
            await conn.execute(f5m_v2_mig.read_text())
        spot_feat_mig = SCRIPTS / "migrate_bn_spot_features.sql"
        if spot_feat_mig.exists():
            await conn.execute(spot_feat_mig.read_text())
        shadow_stop_mig = SCRIPTS / "migrate_shadow_r1_paper_stop.sql"
        if shadow_stop_mig.exists():
            await conn.execute(shadow_stop_mig.read_text())
        shadow_r3_mig = SCRIPTS / "migrate_shadow_r3_premium_flip.sql"
        if shadow_r3_mig.exists():
            await conn.execute(shadow_r3_mig.read_text())
        bal_mig = SCRIPTS / "migrate_account_balance_snapshots.sql"
        if bal_mig.exists():
            await conn.execute(bal_mig.read_text())
        picks_mig = SCRIPTS / "migrate_live_picks.sql"
        if picks_mig.exists():
            await conn.execute(picks_mig.read_text())
        short_v8_mig = SCRIPTS / "migrate_short_v8.sql"
        if short_v8_mig.exists():
            await conn.execute(short_v8_mig.read_text())
        await conn.close()

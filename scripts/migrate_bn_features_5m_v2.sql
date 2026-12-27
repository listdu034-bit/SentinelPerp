-- bn.market_features_5m v2 — carry every collected field (decision 88 §1).
-- Adds 12 columns aggregated from bn.market_features_1m (180d retention) and
-- 13 columns aggregated from raw 7-day-retention tables (bn_book_1m,
-- bn_liquidations, bn_kline_1m, bn_mark_1m).
--
-- Retention & NULL contract:
--   - All columns are nullable with no default (metadata-only ALTER even on
--     compressed TimescaleDB chunks; idempotent via ADD COLUMN IF NOT EXISTS).
--   - Raw-table extras only exist for the last 7 days; older historical rows
--     stay NULL (never 0), except NONE_OBSERVED liquidations which are 0.

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE bn.market_features_5m
    -- From bn.market_features_1m (180d retention)
    ADD COLUMN IF NOT EXISTS bid_depth_10_avg DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_depth_10_avg DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_avg DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_last DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spread_bps_max DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS bid_depth_10bps_usd_min DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_depth_10bps_usd_min DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_mark_index_bps_min DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_mark_index_bps_max DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_10bps_status TEXT,
    ADD COLUMN IF NOT EXISTS high_minute TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS low_minute TIMESTAMPTZ,
    -- From raw public.bn_book_1m (7d retention; NULL before retention, never 0)
    ADD COLUMN IF NOT EXISTS bid_qty_px_5bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_qty_px_5bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS bid_qty_px_25bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_qty_px_25bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS bid_covered_bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_covered_bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS bid_exhausted_minutes SMALLINT,
    ADD COLUMN IF NOT EXISTS ask_exhausted_minutes SMALLINT,
    -- From raw public.bn_liquidations (7d retention; NULL when NOT_COLLECTED
    -- or raw pruned; 0 when NONE_OBSERVED)
    ADD COLUMN IF NOT EXISTS liq_max_single_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS long_liq_count BIGINT,
    ADD COLUMN IF NOT EXISTS short_liq_count BIGINT,
    -- From raw public.bn_kline_1m (7d retention; NULL before retention, never 0)
    ADD COLUMN IF NOT EXISTS taker_buy_volume DOUBLE PRECISION,
    -- From raw public.bn_mark_1m (7d retention; NULL before retention)
    ADD COLUMN IF NOT EXISTS next_funding_time TIMESTAMPTZ;

COMMIT;

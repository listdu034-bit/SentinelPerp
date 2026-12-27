-- Safe rollback for bn.market_features_5m v2 columns (decision 88 §1).

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE IF EXISTS bn.market_features_5m
    DROP COLUMN IF EXISTS bid_depth_10_avg,
    DROP COLUMN IF EXISTS ask_depth_10_avg,
    DROP COLUMN IF EXISTS obi_avg,
    DROP COLUMN IF EXISTS obi_last,
    DROP COLUMN IF EXISTS spread_bps_max,
    DROP COLUMN IF EXISTS bid_depth_10bps_usd_min,
    DROP COLUMN IF EXISTS ask_depth_10bps_usd_min,
    DROP COLUMN IF EXISTS basis_mark_index_bps_min,
    DROP COLUMN IF EXISTS basis_mark_index_bps_max,
    DROP COLUMN IF EXISTS obi_10bps_status,
    DROP COLUMN IF EXISTS high_minute,
    DROP COLUMN IF EXISTS low_minute,
    DROP COLUMN IF EXISTS bid_qty_px_5bps,
    DROP COLUMN IF EXISTS ask_qty_px_5bps,
    DROP COLUMN IF EXISTS bid_qty_px_25bps,
    DROP COLUMN IF EXISTS ask_qty_px_25bps,
    DROP COLUMN IF EXISTS bid_covered_bps,
    DROP COLUMN IF EXISTS ask_covered_bps,
    DROP COLUMN IF EXISTS bid_exhausted_minutes,
    DROP COLUMN IF EXISTS ask_exhausted_minutes,
    DROP COLUMN IF EXISTS liq_max_single_usd,
    DROP COLUMN IF EXISTS long_liq_count,
    DROP COLUMN IF EXISTS short_liq_count,
    DROP COLUMN IF EXISTS taker_buy_volume,
    DROP COLUMN IF EXISTS next_funding_time;

COMMIT;

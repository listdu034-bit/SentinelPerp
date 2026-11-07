-- Stop API (and its feature writers) first. Discards only the eight source-status
-- and source-time columns; other feature values and continuous aggregates remain.
-- If redeployed, the drain recomputes these columns; no separate backfill is needed.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    DROP COLUMN IF EXISTS trade_status,
    DROP COLUMN IF EXISTS book_status,
    DROP COLUMN IF EXISTS oi_status,
    DROP COLUMN IF EXISTS funding_status,
    DROP COLUMN IF EXISTS liq_status,
    DROP COLUMN IF EXISTS oi_time,
    DROP COLUMN IF EXISTS funding_time,
    DROP COLUMN IF EXISTS book_time;
COMMIT;

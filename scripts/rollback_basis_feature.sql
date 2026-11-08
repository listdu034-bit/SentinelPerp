-- Stop API and feature/candle writers; keep raw mark/index candles and revisions.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS basis_feature_invalidations;
ALTER TABLE market_features_1m
    DROP COLUMN IF EXISTS mark_close,
    DROP COLUMN IF EXISTS index_close,
    DROP COLUMN IF EXISTS basis_mark_index_bps,
    DROP COLUMN IF EXISTS basis_status;
COMMIT;

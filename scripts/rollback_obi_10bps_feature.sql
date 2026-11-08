-- Stop new API and feature writer; drop columns, then start old code.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    DROP COLUMN IF EXISTS bid_depth_10bps_usd,
    DROP COLUMN IF EXISTS ask_depth_10bps_usd,
    DROP COLUMN IF EXISTS obi_10bps,
    DROP COLUMN IF EXISTS obi_10bps_status;
COMMIT;

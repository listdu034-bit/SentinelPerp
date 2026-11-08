-- Stop old API and feature writer before migrating; then start the new code.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    ADD COLUMN IF NOT EXISTS bid_depth_10bps_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_depth_10bps_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_10bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_10bps_status TEXT;
COMMIT;

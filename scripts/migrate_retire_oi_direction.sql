-- Deploy: stop the old API -> migrate -> start the new API.
-- Old writers name this column and must be stopped before metadata-only DROP.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m DROP COLUMN IF EXISTS oi_direction;
COMMIT;

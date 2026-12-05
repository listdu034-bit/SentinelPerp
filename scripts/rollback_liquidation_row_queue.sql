-- Stop feature writers before dropping the exact-minute liquidation queue.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS liquidation_feature_invalidations;
COMMIT;

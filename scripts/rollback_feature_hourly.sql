-- Minute features are unchanged. Drop the permanent hourly aggregate.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS feature_hourly;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE feature_hourly ADD COLUMN IF NOT EXISTS top_position_ls_last DOUBLE PRECISION;

COMMIT;

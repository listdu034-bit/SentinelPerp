BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE feature_hourly DROP COLUMN IF EXISTS top_position_ls_last;
COMMIT;

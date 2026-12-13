BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS top_warning_events;
DROP TABLE IF EXISTS top_warning_live;
ALTER TABLE feature_hourly DROP COLUMN IF EXISTS top_position_ls_last;
COMMIT;

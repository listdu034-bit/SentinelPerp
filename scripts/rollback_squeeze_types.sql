-- Rollback squeeze types S1/S2/S3: drop squeeze_type and metrics from cycle_watch_squeeze.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_squeeze_type_check;
ALTER TABLE cycle_watch_squeeze
    DROP COLUMN IF EXISTS metrics,
    DROP COLUMN IF EXISTS squeeze_type;

COMMIT;

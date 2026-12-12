BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS top_warning_days;
DROP TABLE IF EXISTS top_warning_runs;
COMMIT;

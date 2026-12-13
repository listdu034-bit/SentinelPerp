BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS phase_runs;
DROP TABLE IF EXISTS phase_days;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS phase_hour_run;
DROP TABLE IF EXISTS phase_hours;
-- Preserve any still-present daily cycles. The daily writer can rebuild them
-- from phase_days after a rollback.
DELETE FROM phase_cycles WHERE hours IS NOT NULL;
ALTER TABLE phase_cycles
    DROP COLUMN IF EXISTS hours_to_peak,
    DROP COLUMN IF EXISTS hours;
COMMIT;

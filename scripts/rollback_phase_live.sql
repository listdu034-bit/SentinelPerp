BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE phase_days
    DROP COLUMN IF EXISTS base_next,
    DROP COLUMN IF EXISTS above;
COMMIT;

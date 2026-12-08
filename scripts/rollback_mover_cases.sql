-- Drops the automatic-case columns. Cases and mover events stay.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE library_cases DROP COLUMN IF EXISTS source;
ALTER TABLE library_cases DROP COLUMN IF EXISTS review;
ALTER TABLE mover_events DROP COLUMN IF EXISTS case_dismissed_at;
ALTER TABLE mover_events DROP COLUMN IF EXISTS case_skip_reason;
COMMIT;

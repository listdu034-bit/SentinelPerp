-- Rollback red light rule v2 (2026-12-15): remove 'past_top' from top_warning_live.
BEGIN;
SET LOCAL lock_timeout = '2s';

UPDATE top_warning_live SET state = 'none' WHERE state = 'past_top';
ALTER TABLE top_warning_live
    DROP CONSTRAINT IF EXISTS top_warning_live_state_check;
ALTER TABLE top_warning_live
    ADD CONSTRAINT top_warning_live_state_check
    CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit'));

COMMIT;

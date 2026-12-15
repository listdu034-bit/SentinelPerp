-- Red light rule v2 (2026-12-15): extend top_warning_live.state with 'past_top'.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE top_warning_live
    DROP CONSTRAINT IF EXISTS top_warning_live_state_check;
ALTER TABLE top_warning_live
    ADD CONSTRAINT top_warning_live_state_check
    CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit', 'past_top'));

COMMIT;

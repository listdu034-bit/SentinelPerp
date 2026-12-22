-- Rollback forward paper short journal columns on cycle_type_events.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_cycle_type_events_short_unfilled;

ALTER TABLE cycle_type_events
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_exit_reason_check,
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_e1b_reason_check,
    DROP COLUMN IF EXISTS short_e1b_reason,
    DROP COLUMN IF EXISTS short_e1b_net,
    DROP COLUMN IF EXISTS short_alt_net,
    DROP COLUMN IF EXISTS short_censored,
    DROP COLUMN IF EXISTS short_net,
    DROP COLUMN IF EXISTS short_carry,
    DROP COLUMN IF EXISTS short_gross,
    DROP COLUMN IF EXISTS short_exit_reason,
    DROP COLUMN IF EXISTS short_exit_at,
    DROP COLUMN IF EXISTS short_filled_at;

COMMIT;

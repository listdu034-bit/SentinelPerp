-- Rollback X2 trade-style scoring columns on pick_slot_events.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_pick_slot_events_x2_unfilled;

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_x2_exit_reason_check,
    DROP COLUMN IF EXISTS x2_filled_at,
    DROP COLUMN IF EXISTS x2_alt_net,
    DROP COLUMN IF EXISTS x2_net,
    DROP COLUMN IF EXISTS x2_carry,
    DROP COLUMN IF EXISTS x2_gross,
    DROP COLUMN IF EXISTS x2_exit_signal,
    DROP COLUMN IF EXISTS x2_exit_reason,
    DROP COLUMN IF EXISTS x2_exit_at;

COMMIT;

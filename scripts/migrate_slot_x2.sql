-- X2 trade-style scoring on pick_slot_events (2026-12-17, decision 29 part b).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE pick_slot_events
    ADD COLUMN IF NOT EXISTS x2_exit_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS x2_exit_reason TEXT,
    ADD COLUMN IF NOT EXISTS x2_exit_signal TEXT,
    ADD COLUMN IF NOT EXISTS x2_gross DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_carry DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_alt_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_filled_at TIMESTAMPTZ;

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_x2_exit_reason_check;

ALTER TABLE pick_slot_events
    ADD CONSTRAINT pick_slot_events_x2_exit_reason_check
    CHECK (x2_exit_reason IN (
        'sl', 'top_exit', 'time', 'censored', 'pre_deploy'
    ));

CREATE INDEX IF NOT EXISTS idx_pick_slot_events_x2_unfilled
    ON pick_slot_events (entry_bar_time, id)
    WHERE x2_filled_at IS NULL;

UPDATE pick_slot_events
SET x2_filled_at = now(),
    x2_exit_reason = 'pre_deploy'
WHERE x2_filled_at IS NULL;

COMMIT;

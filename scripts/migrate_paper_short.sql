-- Forward paper short journal on cycle_type_events (2026-12-16, decision 27).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_type_events
    ADD COLUMN IF NOT EXISTS short_filled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS short_exit_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS short_exit_reason TEXT,
    ADD COLUMN IF NOT EXISTS short_gross DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_carry DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_censored BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS short_alt_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_e1b_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_e1b_reason TEXT;

ALTER TABLE cycle_type_events
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_exit_reason_check,
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_e1b_reason_check;

ALTER TABLE cycle_type_events
    ADD CONSTRAINT cycle_type_events_short_exit_reason_check
    CHECK (short_exit_reason IN (
        'stop', 'time', 'censored', 'skipped_entry_ge_high', 'pre_deploy'
    )),
    ADD CONSTRAINT cycle_type_events_short_e1b_reason_check
    CHECK (short_e1b_reason IN (
        'stop', 'time', 'squeeze_exit', 'censored', 'skipped_entry_ge_high',
        'pre_deploy'
    ));

CREATE INDEX IF NOT EXISTS idx_cycle_type_events_short_unfilled
    ON cycle_type_events (entry_bar_time, id)
    WHERE short_filled_at IS NULL
      AND kind = 'top'
      AND type IN ('t4_long_crowd', 't2_post_short');

UPDATE cycle_type_events
SET short_filled_at = now(),
    short_exit_reason = 'pre_deploy'
WHERE short_filled_at IS NULL
  AND kind = 'top'
  AND type IN ('t4_long_crowd', 't2_post_short');

COMMIT;

-- Track when bn_symbols.funding_interval_hours last changed (decision 56).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE bn_symbols
    ADD COLUMN IF NOT EXISTS funding_interval_changed_at TIMESTAMPTZ;

COMMIT;

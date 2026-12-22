-- Roll back funding_interval_changed_at on bn_symbols (decision 56).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE bn_symbols
    DROP COLUMN IF EXISTS funding_interval_changed_at;

COMMIT;

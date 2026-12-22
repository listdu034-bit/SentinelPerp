-- Squeeze types S1/S2/S3 (2026-12-16, decision 22): add causal squeeze_type and metrics.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_watch_squeeze
    ADD COLUMN IF NOT EXISTS squeeze_type TEXT,
    ADD COLUMN IF NOT EXISTS metrics JSONB;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_squeeze_type_check;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_squeeze_type_check
    CHECK (squeeze_type IN ('s1_slow', 's2_rocket', 's3_retail_long'));

COMMIT;

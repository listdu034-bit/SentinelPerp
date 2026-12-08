-- Automatic library cases from finished mover events.
-- library_cases and mover_events already exist: migrate_case_library then
-- migrate_mover_events run first. Existing cases are manual and kept.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_cases
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'manual';
ALTER TABLE library_cases
    ADD COLUMN IF NOT EXISTS review TEXT NOT NULL DEFAULT 'kept';

DO $mover_cases$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'library_cases_source_check'
    ) THEN
        ALTER TABLE library_cases
            ADD CONSTRAINT library_cases_source_check
            CHECK (source IN ('manual', 'mover'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'library_cases_review_check'
    ) THEN
        ALTER TABLE library_cases
            ADD CONSTRAINT library_cases_review_check
            CHECK (review IN ('pending', 'kept'));
    END IF;
END
$mover_cases$;

ALTER TABLE mover_events
    ADD COLUMN IF NOT EXISTS case_dismissed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS case_skip_reason TEXT;

COMMIT;

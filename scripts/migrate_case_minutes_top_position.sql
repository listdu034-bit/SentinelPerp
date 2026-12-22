BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_case_minutes
    ADD COLUMN IF NOT EXISTS top_position_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_position_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_position_ls_time TIMESTAMPTZ;
COMMIT;

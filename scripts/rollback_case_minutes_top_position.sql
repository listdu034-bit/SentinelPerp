BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE IF EXISTS library_case_minutes
    DROP COLUMN IF EXISTS top_position_ls_ratio,
    DROP COLUMN IF EXISTS top_position_ls_status,
    DROP COLUMN IF EXISTS top_position_ls_time;
COMMIT;

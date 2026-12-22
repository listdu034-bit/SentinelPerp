-- Rollback hindsight rise/top labels on library_cycles.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_library_cycles_top_type;
DROP INDEX IF EXISTS idx_library_cycles_rise_type;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_st_type_basis_check,
    DROP CONSTRAINT IF EXISTS library_cycles_top_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_rise_type_check,
    DROP COLUMN IF EXISTS st_type_basis,
    DROP COLUMN IF EXISTS top_type,
    DROP COLUMN IF EXISTS rise_type;

COMMIT;

-- Rollback fall-phase shape labels on library_cycles (decision 29).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_library_cycles_fall_type;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_basis_check,
    DROP COLUMN IF EXISTS fall_metrics,
    DROP COLUMN IF EXISTS fall_type_basis,
    DROP COLUMN IF EXISTS fall_type;

COMMIT;

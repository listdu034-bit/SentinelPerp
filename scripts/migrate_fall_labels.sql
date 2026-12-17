-- Fall-phase shape labels (F1..F5) on completed library_cycles (decision 29).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_cycles
    ADD COLUMN IF NOT EXISTS fall_type TEXT,
    ADD COLUMN IF NOT EXISTS fall_type_basis TEXT,
    ADD COLUMN IF NOT EXISTS fall_metrics JSONB;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_basis_check;

ALTER TABLE library_cycles
    ADD CONSTRAINT library_cycles_fall_type_check
    CHECK (fall_type IN (
        'f1_waterfall',
        'f2_stairstep',
        'f3_squeeze_bounce',
        'f4_sideways',
        'f5_other'
    )),
    ADD CONSTRAINT library_cycles_fall_type_basis_check
    CHECK (fall_type_basis IN ('full', 'price_only'));

CREATE INDEX IF NOT EXISTS idx_library_cycles_fall_type
    ON library_cycles (fall_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND fall_type IS NOT NULL;

COMMIT;

-- Hindsight rise/top labels (S1..S5, T1..T5) on completed library_cycles (decision 32).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_cycles
    ADD COLUMN IF NOT EXISTS rise_type TEXT,
    ADD COLUMN IF NOT EXISTS top_type TEXT,
    ADD COLUMN IF NOT EXISTS st_type_basis TEXT;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_rise_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_top_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_st_type_basis_check;

ALTER TABLE library_cycles
    ADD CONSTRAINT library_cycles_rise_type_check
    CHECK (rise_type IN (
        's1_slow',
        's2_rocket',
        's3_retail_long',
        's4_build',
        's5_other'
    )),
    ADD CONSTRAINT library_cycles_top_type_check
    CHECK (top_type IN (
        't1_blowoff',
        't2_post_short',
        't3_platform',
        't4_long_crowd',
        't5_other'
    )),
    ADD CONSTRAINT library_cycles_st_type_basis_check
    CHECK (st_type_basis IN ('full', 'insufficient'));

CREATE INDEX IF NOT EXISTS idx_library_cycles_rise_type
    ON library_cycles (rise_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND rise_type IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_library_cycles_top_type
    ON library_cycles (top_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND top_type IS NOT NULL;

COMMIT;

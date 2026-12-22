BEGIN;
ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_status_check,
    DROP CONSTRAINT IF EXISTS library_cycles_end_reason_check,
    DROP CONSTRAINT IF EXISTS library_cycles_check,
    DROP CONSTRAINT IF EXISTS library_cycles_completion_check;

-- Prior end rules cannot establish completion. Replay available hourly data.
UPDATE library_cycles SET status='abandoned', end_reason='unverified',
    end_at=coalesce(end_at,evaluated_at,trigger_at)
WHERE status='closed' OR (status='open' AND end_reason IS NULL
    AND NOT EXISTS (SELECT FROM pg_attribute
        WHERE attrelid='library_cycles'::regclass AND attname='low_at' AND NOT attisdropped));

ALTER TABLE library_cycles
    ADD COLUMN IF NOT EXISTS low_at timestamptz,
    ADD COLUMN IF NOT EXISTS low_price float8,
    ADD COLUMN IF NOT EXISTS top_at timestamptz GENERATED ALWAYS AS (extreme_at) STORED,
    ADD COLUMN IF NOT EXISTS top_price float8 GENERATED ALWAYS AS (extreme_price) STORED,
    ADD COLUMN IF NOT EXISTS rise_pct float8 GENERATED ALWAYS AS (move_pct * 100) STORED,
    ADD COLUMN IF NOT EXISTS fall_pct float8,
    ADD COLUMN IF NOT EXISTS hours_up float8,
    ADD COLUMN IF NOT EXISTS hours_down float8,
    ADD CONSTRAINT library_cycles_status_check CHECK (status IN ('open','complete','abandoned')),
    ADD CONSTRAINT library_cycles_end_reason_check CHECK (end_reason IN ('round_trip','settled','stale','unverified')),
    ADD CONSTRAINT library_cycles_completion_check CHECK ((status='open') = (end_at IS NULL));
CREATE INDEX IF NOT EXISTS library_cycles_complete_top
    ON library_cycles (top_at DESC, id DESC) WHERE direction='up' AND status='complete';
CREATE TABLE IF NOT EXISTS library_cycle_analyses (
    cycle_id bigint PRIMARY KEY REFERENCES library_cycles(id) ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','completed','failed')),
    model text,
    prompt_version text,
    text text,
    error text,
    attempts integer NOT NULL DEFAULT 0,
    next_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now()
);
COMMIT;

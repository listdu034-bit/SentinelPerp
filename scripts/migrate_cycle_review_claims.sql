-- Review worker claims table for exported cycle review batches.
BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_review_claims_mig$
DECLARE
    sch TEXT;
    target_schemas TEXT[];
BEGIN
    IF current_schema() IN ('public', 'bn') THEN
        target_schemas := ARRAY['public', 'bn'];
    ELSE
        target_schemas := ARRAY[current_schema()];
    END IF;

    FOREACH sch IN ARRAY target_schemas LOOP
        IF to_regclass(format('%I.library_cycles', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.library_cycle_review_claims ('
            '    cycle_id BIGINT PRIMARY KEY '
            '        CONSTRAINT library_cycle_review_claims_cycle_id_fkey '
            '        REFERENCES %I.library_cycles(id) ON DELETE CASCADE,'
            '    claimed_until TIMESTAMPTZ,'
            '    attempts INTEGER NOT NULL DEFAULT 0 '
            '        CONSTRAINT library_cycle_review_claims_attempts_check '
            '        CHECK (attempts >= 0 AND attempts <= 3),'
            '    stage TEXT NOT NULL DEFAULT ''initial'' '
            '        CONSTRAINT library_cycle_review_claims_stage_check '
            '        CHECK (stage IN (''initial'', ''invalid_retry'', ''tiebreaker'')),'
            '    state JSONB NOT NULL DEFAULT ''{}''::jsonb,'
            '    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()'
            ')',
            sch,
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_review_claims_until '
            'ON %I.library_cycle_review_claims (claimed_until)',
            sch
        );
    END LOOP;
END
$cycle_review_claims_mig$;

COMMIT;

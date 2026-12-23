-- AI review audit log and 'rejected' status on library_cycles (decision 63).
BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_reviews_mig$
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
            'ALTER TABLE %I.library_cycles '
            'DROP CONSTRAINT IF EXISTS library_cycles_status_check',
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.library_cycles '
            'ADD CONSTRAINT library_cycles_status_check '
            'CHECK (status IN (''open'', ''complete'', ''abandoned'', ''rejected''))',
            sch
        );

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.library_cycle_reviews ('
            '    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,'
            '    cycle_id BIGINT CONSTRAINT library_cycle_reviews_cycle_id_fkey '
            '        REFERENCES %I.library_cycles(id) ON DELETE SET NULL,'
            '    symbol TEXT NOT NULL,'
            '    trigger_at TIMESTAMPTZ NOT NULL,'
            '    verdict TEXT NOT NULL '
            '        CONSTRAINT library_cycle_reviews_verdict_check '
            '        CHECK (verdict IN '
            '            (''keep'', ''adjust'', ''reject'', ''invalid'', ''error'')),'
            '    error TEXT,'
            '    old_bounds JSONB,'
            '    new_bounds JSONB,'
            '    reason TEXT,'
            '    model TEXT,'
            '    prompt_version TEXT,'
            '    raw JSONB,'
            '    reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    applied BOOLEAN NOT NULL DEFAULT FALSE'
            ')',
            sch,
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.library_cycle_reviews '
            'DROP CONSTRAINT IF EXISTS library_cycle_reviews_verdict_check',
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.library_cycle_reviews '
            'ADD CONSTRAINT library_cycle_reviews_verdict_check '
            'CHECK (verdict IN '
            '    (''keep'', ''adjust'', ''reject'', ''invalid'', ''error''))',
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_reviews_cycle_id '
            'ON %I.library_cycle_reviews (cycle_id, id DESC)',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_reviews_symbol_trigger '
            'ON %I.library_cycle_reviews (symbol, trigger_at, id DESC)',
            sch
        );
    END LOOP;
END
$cycle_reviews_mig$;

COMMIT;

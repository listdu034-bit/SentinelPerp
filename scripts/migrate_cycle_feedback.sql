-- Decision 65 (PR 1): user, rule, and disagreement feedback corpus for
-- Binance cycle review (learning judge). Keyed by (symbol, trigger_at) with
-- ON DELETE SET NULL on cycle_id so rows survive --replace rebuilds.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_feedback_mig$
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
        IF to_regclass(format('%I.library_cycles', sch)) IS NULL
           OR to_regclass(format('%I.library_cycle_reviews', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.library_cycle_feedback ('
            '    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,'
            '    cycle_id BIGINT CONSTRAINT library_cycle_feedback_cycle_id_fkey '
            '        REFERENCES %I.library_cycles(id) ON DELETE SET NULL,'
            '    symbol TEXT NOT NULL,'
            '    trigger_at TIMESTAMPTZ NOT NULL,'
            '    source TEXT NOT NULL '
            '        CONSTRAINT library_cycle_feedback_source_check '
            '        CHECK (source IN (''user'', ''rule'', ''disagreement'')),'
            '    label TEXT NOT NULL '
            '        CONSTRAINT library_cycle_feedback_label_check '
            '        CHECK (label IN (''wrong'', ''right'')),'
            '    note TEXT,'
            '    bounds JSONB,'
            '    signature JSONB,'
            '    pivots_summary TEXT,'
            '    verdict TEXT,'
            '    reason TEXT,'
            '    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    resolved_at TIMESTAMPTZ,'
            '    resolved_review_id BIGINT '
            '        CONSTRAINT library_cycle_feedback_resolved_review_id_fkey '
            '        REFERENCES %I.library_cycle_reviews(id) ON DELETE SET NULL'
            ')',
            sch,
            sch,
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_cycle_id '
            'ON %I.library_cycle_feedback (cycle_id, id DESC)',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_sym_trig '
            'ON %I.library_cycle_feedback (symbol, trigger_at, id DESC)',
            sch
        );
        EXECUTE format(
            'CREATE UNIQUE INDEX IF NOT EXISTS idx_library_cycle_feedback_open_user '
            'ON %I.library_cycle_feedback (cycle_id) '
            'WHERE source = ''user'' AND resolved_at IS NULL AND cycle_id IS NOT NULL',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_source_created '
            'ON %I.library_cycle_feedback (source, created_at DESC)',
            sch
        );
    END LOOP;
END
$cycle_feedback_mig$;

COMMIT;

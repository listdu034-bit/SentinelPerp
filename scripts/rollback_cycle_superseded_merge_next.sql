-- Rollback for scripts/migrate_cycle_superseded_merge_next.sql (decision 78).
-- Deploy rollback order: roll back application code first, then run this script.
-- Preserves all rows (no deletes/table drops).

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_superseded_merge_next_rb$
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
        IF to_regclass(format('%I.library_cycles', sch)) IS NOT NULL THEN
            EXECUTE format(
                'UPDATE %I.library_cycles '
                'SET status = ''abandoned'' '
                'WHERE status = ''superseded''',
                sch
            );
            EXECUTE format(
                'UPDATE %I.library_cycles '
                'SET sources = array_remove(sources, ''superseded_detector'') '
                'WHERE ''superseded_detector'' = ANY(sources)',
                sch
            );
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
                'ALTER TABLE %I.library_cycles '
                'DROP CONSTRAINT IF EXISTS library_cycles_sources_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.library_cycles '
                'ADD CONSTRAINT library_cycles_sources_check '
                'CHECK (sources <@ ARRAY[''detector'', ''legacy'']::text[])',
                sch
            );
        END IF;

        IF to_regclass(format('%I.library_cycle_reviews', sch)) IS NOT NULL THEN
            EXECUTE format(
                'UPDATE %I.library_cycle_reviews '
                'SET verdict = ''adjust'', applied = FALSE '
                'WHERE verdict = ''merge_next''',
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
                'CHECK (verdict IN ('
                '    ''keep'', ''adjust'', ''reject'', ''invalid'', ''error'''
                '))',
                sch
            );
        END IF;

        IF to_regclass(format('%I.library_cycle_feedback', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.library_cycle_feedback '
                'DROP COLUMN IF EXISTS resolution_note',
                sch
            );
        END IF;
    END LOOP;
END
$cycle_superseded_merge_next_rb$;

COMMIT;

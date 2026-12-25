-- Decision 78: add 'superseded' status and 'superseded_detector' source on
-- library_cycles, 'merge_next' verdict on library_cycle_reviews, and
-- resolution_note on library_cycle_feedback (both public and bn schemas).
-- No data is dropped.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_superseded_merge_next_mig$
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
                'ALTER TABLE %I.library_cycles '
                'DROP CONSTRAINT IF EXISTS library_cycles_status_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.library_cycles '
                'ADD CONSTRAINT library_cycles_status_check '
                'CHECK (status IN ('
                '    ''open'', ''complete'', ''abandoned'', ''rejected'', ''superseded'''
                '))',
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
                'CHECK (sources <@ ARRAY['
                '    ''detector'', ''legacy'', ''superseded_detector'''
                ']::text[])',
                sch
            );
        END IF;

        IF to_regclass(format('%I.library_cycle_reviews', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.library_cycle_reviews '
                'DROP CONSTRAINT IF EXISTS library_cycle_reviews_verdict_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.library_cycle_reviews '
                'ADD CONSTRAINT library_cycle_reviews_verdict_check '
                'CHECK (verdict IN ('
                '    ''keep'', ''adjust'', ''reject'', ''merge_next'', '
                '    ''invalid'', ''error'''
                '))',
                sch
            );
        END IF;

        IF to_regclass(format('%I.library_cycle_feedback', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.library_cycle_feedback '
                'ADD COLUMN IF NOT EXISTS resolution_note TEXT',
                sch
            );
        END IF;
    END LOOP;
END
$cycle_superseded_merge_next_mig$;

COMMIT;

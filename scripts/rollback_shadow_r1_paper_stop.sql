-- Rollback for scripts/migrate_shadow_r1_paper_stop.sql.
-- Deploy rollback order: roll back application code first, then run this script.
-- Preserves all rows (no deletes/table drops).

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_r1_paper_stop_rb$
DECLARE
    sch TEXT;
    target_schemas TEXT[];
BEGIN
    IF current_schema() IN ('public', 'bn') THEN
        target_schemas := ARRAY['bn'];
    ELSE
        target_schemas := ARRAY[current_schema()];
    END IF;

    FOREACH sch IN ARRAY target_schemas LOOP
        IF to_regclass(format('%I.shadow_signal_events', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'UPDATE %I.shadow_signal_events '
            'SET paired_exit_reason = NULL '
            'WHERE paired_exit_reason = ''stopped_by_user''',
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.shadow_signal_events '
            'DROP CONSTRAINT IF EXISTS shadow_signal_events_paired_exit_reason_check',
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.shadow_signal_events '
            'ADD CONSTRAINT shadow_signal_events_paired_exit_reason_check '
            'CHECK ('
            '    paired_exit_reason IS NULL '
            '    OR paired_exit_reason IN (''r2_exit'', ''trail15'', ''timeout_72h'')'
            ')',
            sch
        );
    END LOOP;
END
$shadow_r1_paper_stop_rb$;

COMMIT;

-- Rollback for scripts/migrate_shadow_r3_premium_flip.sql.
-- Deploy rollback order: roll back application code first, then run this script.
-- Preserves existing event rows (no deletes from shadow_signal_events).

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_r3_premium_flip_rb$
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
        EXECUTE format('DROP TABLE IF EXISTS %I.shadow_r3_cooldown', sch);

        IF to_regclass(format('%I.shadow_signal_events', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'DROP CONSTRAINT IF EXISTS shadow_signal_events_group_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'ADD CONSTRAINT shadow_signal_events_group_check '
                'CHECK ('
                '    (signal = ''A'' AND signal_group IN (''short_keg'', ''normal'', ''long_keg'')) '
                '    OR (signal = ''B'' AND signal_group IN (''crowded'', ''control''))'
                ') NOT VALID',
                sch
            );

            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'DROP CONSTRAINT IF EXISTS shadow_signal_events_signal_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'ADD CONSTRAINT shadow_signal_events_signal_check '
                'CHECK (signal IN (''A'', ''B'')) NOT VALID',
                sch
            );
        END IF;

        IF to_regclass(format('%I.shadow_bars15', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.shadow_bars15 '
                'DROP COLUMN IF EXISTS basis',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.shadow_bars15 '
                'DROP COLUMN IF EXISTS fr',
                sch
            );
        END IF;
    END LOOP;
END
$shadow_r3_premium_flip_rb$;

COMMIT;

-- Rollback for scripts/migrate_library_cycle_reports_v4_archive.sql (decision 92).
-- Safety guard: refuses to drop library_cycle_reports_v4_archive if it contains
-- any archived v4 rows, so production archives cannot be destroyed silently.
-- CI roundtrip tests on an empty table still pass cleanly.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $v4_archive_rb$
DECLARE
    sch TEXT;
    target_schemas TEXT[];
    has_rows BOOLEAN;
BEGIN
    IF current_schema() IN ('public', 'bn') THEN
        target_schemas := ARRAY['public', 'bn'];
    ELSE
        target_schemas := ARRAY[current_schema()];
    END IF;

    FOREACH sch IN ARRAY target_schemas LOOP
        IF to_regclass(format('%I.library_cycle_reports_v4_archive', sch)) IS NOT NULL THEN
            EXECUTE format(
                'SELECT EXISTS (SELECT 1 FROM %I.library_cycle_reports_v4_archive LIMIT 1)',
                sch
            ) INTO has_rows;
            IF has_rows THEN
                RAISE EXCEPTION
                    'Refusing to drop non-empty %.library_cycle_reports_v4_archive; '
                    'restore or export archived v4 reports before rolling back',
                    sch;
            END IF;
            EXECUTE format(
                'DROP TABLE IF EXISTS %I.library_cycle_reports_v4_archive',
                sch
            );
        END IF;

        IF to_regclass(format('%I.library_cycle_reports', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.library_cycle_reports '
                'DROP COLUMN IF EXISTS generated_at',
                sch
            );
        END IF;
    END LOOP;
END
$v4_archive_rb$;

COMMIT;

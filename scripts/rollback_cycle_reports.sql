-- Rollback for scripts/migrate_cycle_reports.sql (decision 79).
-- Deploy rollback order: roll back application code first, then run this script.
-- Never touches library_cycle_analyses or library_cycles.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_reports_rb$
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
        EXECUTE format('DROP TABLE IF EXISTS %I.library_cycle_reports', sch);
    END LOOP;
END
$cycle_reports_rb$;

COMMIT;

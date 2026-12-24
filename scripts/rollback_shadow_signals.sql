-- Rollback for scripts/migrate_shadow_signals.sql.
-- Deploy rollback order: roll back application code first, then run this script.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_signals_rb$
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
        EXECUTE format('DROP TABLE IF EXISTS %I.shadow_signal_events', sch);
        EXECUTE format('DROP TABLE IF EXISTS %I.shadow_bars15', sch);
    END LOOP;
END
$shadow_signals_rb$;

COMMIT;

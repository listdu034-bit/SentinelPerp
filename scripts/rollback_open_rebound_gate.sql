-- Rollback for scripts/migrate_open_rebound_gate.sql.
-- Deploy rollback order: roll back application code first, then run this script.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $open_rebound_gate_rb$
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
            'DROP COLUMN IF EXISTS breakout_at, '
            'DROP COLUMN IF EXISTS prior_high_close',
            sch
        );
    END LOOP;
END
$open_rebound_gate_rb$;

COMMIT;

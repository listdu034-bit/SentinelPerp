-- Roll back AI cycle reviews table and 'rejected' status (decision 63).
BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_reviews_rb$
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
        EXECUTE format('DROP TABLE IF EXISTS %I.library_cycle_reviews', sch);

        IF to_regclass(format('%I.library_cycles', sch)) IS NOT NULL THEN
            EXECUTE format(
                'UPDATE %I.library_cycles SET status = ''abandoned'' '
                'WHERE status = ''rejected''',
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
                'CHECK (status IN (''open'', ''complete'', ''abandoned''))',
                sch
            );
        END IF;
    END LOOP;
END
$cycle_reviews_rb$;

COMMIT;

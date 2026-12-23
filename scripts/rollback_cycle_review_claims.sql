-- Roll back review worker claims table.
BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_review_claims_rb$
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
        EXECUTE format('DROP TABLE IF EXISTS %I.library_cycle_review_claims', sch);
    END LOOP;
END
$cycle_review_claims_rb$;

COMMIT;

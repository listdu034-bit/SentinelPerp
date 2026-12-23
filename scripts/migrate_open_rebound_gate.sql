-- Decision 64 (Option B): store causal prior 7-day max hourly close and
-- first breakout hour on library_cycles so Binance open-cycle consumers can
-- hide crash rebounds until hourly close strictly exceeds prior_high_close.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $open_rebound_gate_mig$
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
            'ADD COLUMN IF NOT EXISTS prior_high_close DOUBLE PRECISION, '
            'ADD COLUMN IF NOT EXISTS breakout_at TIMESTAMPTZ',
            sch
        );
    END LOOP;
END
$open_rebound_gate_mig$;

COMMIT;

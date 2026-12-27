-- User 12-27: stop R1 paper trade ("停掉R1的模拟单").
-- Widen bn.shadow_signal_events.paired_exit_reason CHECK constraint to allow
-- 'stopped_by_user' so open R1 paper trades can be closed once when
-- shadow_r1_paper_enabled is False. No data is dropped.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_r1_paper_stop_mig$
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
            'ALTER TABLE %I.shadow_signal_events '
            'DROP CONSTRAINT IF EXISTS shadow_signal_events_paired_exit_reason_check',
            sch
        );
        EXECUTE format(
            'ALTER TABLE %I.shadow_signal_events '
            'ADD CONSTRAINT shadow_signal_events_paired_exit_reason_check '
            'CHECK ('
            '    paired_exit_reason IS NULL '
            '    OR paired_exit_reason IN ('
            '        ''r2_exit'', ''trail15'', ''timeout_72h'', ''stopped_by_user'''
            '    )'
            ')',
            sch
        );
    END LOOP;
END
$shadow_r1_paper_stop_mig$;

COMMIT;

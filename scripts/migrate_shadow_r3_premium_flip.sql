-- User 12-27 / Decision 84: add formal rule R3 ("上涨中散户转空 + 新空单进场（溢价）").
-- 1) Add raw funding rate (fr) and mark-vs-index basis (basis) columns to shadow_bars15.
-- 2) Widen shadow_signal_events signal & group CHECK constraints for signal='C',
--    signal_group='premium_flip'.
-- 3) Add tiny per-symbol cooldown state table shadow_r3_cooldown so the 24h (96-bar)
--    up/low breakout cooldown matches s8_proto.py exactly across ticks & restarts.
-- No data is dropped.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_r3_premium_flip_mig$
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
        IF to_regclass(format('%I.shadow_bars15', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.shadow_bars15 '
                'ADD COLUMN IF NOT EXISTS fr DOUBLE PRECISION',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.shadow_bars15 '
                'ADD COLUMN IF NOT EXISTS basis DOUBLE PRECISION',
                sch
            );
        END IF;

        IF to_regclass(format('%I.shadow_signal_events', sch)) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'DROP CONSTRAINT IF EXISTS shadow_signal_events_signal_check',
                sch
            );
            EXECUTE format(
                'ALTER TABLE %I.shadow_signal_events '
                'ADD CONSTRAINT shadow_signal_events_signal_check '
                'CHECK (signal IN (''A'', ''B'', ''C''))',
                sch
            );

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
                '    OR (signal = ''B'' AND signal_group IN (''crowded'', ''control'')) '
                '    OR (signal = ''C'' AND signal_group = ''premium_flip'')'
                ')',
                sch
            );
        END IF;

        IF to_regclass(format('%I.market_features_1m', sch)) IS NOT NULL THEN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I.shadow_r3_cooldown ('
                '    symbol TEXT PRIMARY KEY,'
                '    last_breakout_tb TIMESTAMPTZ NOT NULL'
                ')',
                sch
            );
        END IF;
    END LOOP;
END
$shadow_r3_premium_flip_mig$;

COMMIT;

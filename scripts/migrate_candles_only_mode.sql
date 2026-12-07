-- Widen collection_modes.mode. Rows and history stay as they are.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $$
DECLARE
    constraint_name text;
    definition text;
BEGIN
    IF to_regclass('collection_modes') IS NULL THEN
        RAISE EXCEPTION
            'collection_modes is missing; apply migrate_collection_modes first';
    END IF;
    FOR constraint_name, definition IN
        SELECT con.conname, pg_get_constraintdef(con.oid)
        FROM pg_constraint con
        WHERE con.conrelid = to_regclass('collection_modes')
          AND con.contype = 'c'
    LOOP
        IF definition LIKE '%mode%'
           AND definition LIKE '%reference%'
           AND position('candles_only' in definition) = 0 THEN
            EXECUTE format(
                'ALTER TABLE collection_modes DROP CONSTRAINT %I',
                constraint_name
            );
        END IF;
    END LOOP;
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint con
        WHERE con.conrelid = to_regclass('collection_modes')
          AND con.contype = 'c'
          AND position('candles_only' in pg_get_constraintdef(con.oid)) > 0
    ) THEN
        ALTER TABLE collection_modes
            ADD CONSTRAINT collection_modes_mode_check
            CHECK (mode IN ('reference', 'candles_only'));
    END IF;
END $$;
COMMIT;

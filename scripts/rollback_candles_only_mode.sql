-- A historical candles_only row still violates the narrower check, so this
-- refuses while any such row exists. History stays; nothing is deleted.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $$
BEGIN
    IF to_regclass('collection_modes') IS NULL THEN
        RETURN;
    END IF;
    IF EXISTS (
        SELECT 1 FROM collection_modes WHERE mode = 'candles_only'
    ) THEN
        RAISE EXCEPTION
            'candles_only rows exist; switch them away before rollback';
    END IF;
    ALTER TABLE collection_modes
        DROP CONSTRAINT IF EXISTS collection_modes_mode_check;
    ALTER TABLE collection_modes
        ADD CONSTRAINT collection_modes_mode_check
        CHECK (mode IN ('reference'));
END $$;
COMMIT;

-- First PUT every reference symbol back to full and wait for its effective minute.
-- Preserve history: dropping it would silently reinterpret historical minutes.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $$ BEGIN
    IF to_regclass('collection_modes') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM collection_modes WHERE valid_to IS NULL
                   OR valid_to > now()) THEN
            RAISE EXCEPTION 'Return all symbols to full and wait before rollback';
        END IF;
    END IF;
END $$;
-- History and cvd_status deliberately remain for exact recomputation on re-upgrade.
COMMIT;

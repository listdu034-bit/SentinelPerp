-- Rollback for scripts/migrate_short_v8.sql.
-- Deploy rollback order: roll back application code first, then run this script.
--
-- Data-safety & clean-schema guarantees:
--   1. Copies bn.v8_trades and bn.v8_scans into *_backup tables ONLY when rows
--      exist so an empty CI migration roundtrip leaves no leftover tables.
--   2. Never overwrites an existing non-empty backup table: renames it first
--      with a UTC timestamp suffix before creating the fresh backup.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $$
DECLARE
    has_rows BOOLEAN := FALSE;
    backup_exists BOOLEAN := FALSE;
    backup_rows BIGINT := 0;
    utc_suffix TEXT := to_char(now() AT TIME ZONE 'UTC', 'YYYYMMDD_HH24MISS');
    tbl_pair TEXT[];
    src_tbl TEXT;
    bak_tbl TEXT;
    archived_tbl TEXT;
    idx INTEGER;
BEGIN
    FOREACH tbl_pair SLICE 1 IN ARRAY ARRAY[
        ARRAY['v8_trades', 'v8_trades_backup'],
        ARRAY['v8_scans', 'v8_scans_backup']
    ]
    LOOP
        src_tbl := tbl_pair[1];
        bak_tbl := tbl_pair[2];
        IF to_regclass(format('bn.%I', src_tbl)) IS NULL THEN
            CONTINUE;
        END IF;
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM bn.%I)', src_tbl)
            INTO has_rows;
        IF NOT has_rows THEN
            CONTINUE;
        END IF;
        SELECT to_regclass(format('bn.%I', bak_tbl)) IS NOT NULL
            INTO backup_exists;
        IF backup_exists THEN
            EXECUTE format('SELECT count(*) FROM bn.%I', bak_tbl)
                INTO backup_rows;
            IF backup_rows > 0 THEN
                archived_tbl := bak_tbl || '_' || utc_suffix;
                idx := 1;
                WHILE to_regclass(format('bn.%I', archived_tbl)) IS NOT NULL LOOP
                    archived_tbl := bak_tbl || '_' || utc_suffix || '_' || idx::TEXT;
                    idx := idx + 1;
                END LOOP;
                EXECUTE format(
                    'ALTER TABLE bn.%I RENAME TO %I',
                    bak_tbl,
                    archived_tbl
                );
            ELSE
                EXECUTE format('DROP TABLE bn.%I', bak_tbl);
            END IF;
        END IF;
        EXECUTE format(
            'CREATE TABLE bn.%I AS TABLE bn.%I',
            bak_tbl,
            src_tbl
        );
    END LOOP;
END $$;

DROP INDEX IF EXISTS bn.idx_bn_v8_trades_symbol_closed;
DROP INDEX IF EXISTS bn.idx_bn_v8_trades_shadow_active;
DROP INDEX IF EXISTS bn.idx_bn_v8_trades_scorecard;
DROP INDEX IF EXISTS bn.idx_bn_v8_trades_state_exit;
DROP INDEX IF EXISTS bn.idx_bn_v8_trades_one_active_per_symbol;
DROP TABLE IF EXISTS bn.v8_trades;
DROP TABLE IF EXISTS bn.v8_scans;

COMMIT;

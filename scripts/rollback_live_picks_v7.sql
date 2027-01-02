-- Rollback for scripts/migrate_live_picks_v7.sql.
-- Deploy rollback order: roll back application code first, then run this script.
--
-- Data-safety & clean-schema guarantees:
--   1. Copies bn.live_picks, bn.live_pick_checks, and bn.live_pick_watches into
--      *_v7_backup tables ONLY when rule_version = 7 picks or watch rows exist.
--   2. Never overwrites an existing non-empty backup table: renames it first with
--      a UTC timestamp suffix before creating the fresh backup.
--   3. Keeps the widened exit_reason CHECK constraint (`bn_live_picks_exit_reason_check`)
--      so existing v7 exit reasons remain valid after rollback.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $$
DECLARE
    has_rv BOOLEAN := FALSE;
    has_v7_picks BOOLEAN := FALSE;
    has_v7_watches BOOLEAN := FALSE;
    backup_exists BOOLEAN := FALSE;
    backup_rows BIGINT := 0;
    utc_suffix TEXT := to_char(now() AT TIME ZONE 'UTC', 'YYYYMMDD_HH24MISS');
    tbl_pair TEXT[];
    src_tbl TEXT;
    bak_tbl TEXT;
    archived_tbl TEXT;
    idx INTEGER;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_picks'
          AND column_name = 'rule_version'
    ) INTO has_rv;

    IF has_rv THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM bn.live_picks WHERE rule_version = 7)'
            INTO has_v7_picks;
    END IF;

    IF to_regclass('bn.live_pick_watches') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM bn.live_pick_watches)'
            INTO has_v7_watches;
    END IF;

    IF has_v7_picks OR has_v7_watches THEN
        FOREACH tbl_pair SLICE 1 IN ARRAY ARRAY[
            ARRAY['live_picks', 'live_picks_v7_backup'],
            ARRAY['live_pick_checks', 'live_pick_checks_v7_backup'],
            ARRAY['live_pick_watches', 'live_pick_watches_v7_backup']
        ]
        LOOP
            src_tbl := tbl_pair[1];
            bak_tbl := tbl_pair[2];
            IF to_regclass(format('bn.%I', src_tbl)) IS NULL THEN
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
    END IF;
END $$;

ALTER TABLE bn.live_pick_checks
    DROP COLUMN IF EXISTS v7_missing,
    DROP COLUMN IF EXISTS v7_active,
    DROP COLUMN IF EXISTS v7_story,
    DROP COLUMN IF EXISTS v7_state;

-- Note: bn_live_picks_exit_reason_check is intentionally kept wide (never narrowed)
-- so existing v7 exit reasons remain valid after rollback.

ALTER TABLE bn.live_picks
    DROP COLUMN IF EXISTS latest_v7_missing,
    DROP COLUMN IF EXISTS latest_v7_story,
    DROP COLUMN IF EXISTS latest_v7_state,
    DROP COLUMN IF EXISTS exit_delay_bars,
    DROP COLUMN IF EXISTS cycle_ended,
    DROP COLUMN IF EXISTS cycle_over_reached,
    DROP COLUMN IF EXISTS dip_seen,
    DROP COLUMN IF EXISTS buy_story,
    DROP COLUMN IF EXISTS mark_story,
    DROP COLUMN IF EXISTS entry_low,
    DROP COLUMN IF EXISTS mark_low,
    DROP COLUMN IF EXISTS mark_price,
    DROP COLUMN IF EXISTS mark_bar,
    DROP COLUMN IF EXISTS watch_tag,
    DROP COLUMN IF EXISTS watch_route;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_picks'
          AND column_name = 'rule_version'
    ) THEN
        ALTER TABLE bn.live_picks ALTER COLUMN rule_version SET DEFAULT 6;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_pick_scans'
          AND column_name = 'rule_version'
    ) THEN
        ALTER TABLE bn.live_pick_scans ALTER COLUMN rule_version SET DEFAULT 6;
    END IF;
END $$;

DROP INDEX IF EXISTS bn.idx_bn_live_pick_watches_updated;
DROP TABLE IF EXISTS bn.live_pick_watches;

COMMIT;

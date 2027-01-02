-- Rollback for scripts/migrate_live_picks.sql.
-- Deploy rollback order: roll back application code first, then run this script.
-- Drops any empty v6/v7 backup tables left in schema bn; refuses with a clear error
-- if any backup table still holds recorded rows.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $$
DECLARE
    tbl TEXT;
    n_rows BIGINT;
BEGIN
    FOR tbl IN
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'bn'
          AND (
              table_name LIKE 'live\_picks\_v6\_backup%' ESCAPE '\'
              OR table_name LIKE 'live\_pick\_checks\_v6\_backup%' ESCAPE '\'
              OR table_name LIKE 'live\_picks\_v7\_backup%' ESCAPE '\'
              OR table_name LIKE 'live\_pick\_checks\_v7\_backup%' ESCAPE '\'
              OR table_name LIKE 'live\_pick\_watches\_v7\_backup%' ESCAPE '\'
          )
        ORDER BY table_name
    LOOP
        EXECUTE format('SELECT count(*) FROM bn.%I', tbl) INTO n_rows;
        IF n_rows > 0 THEN
            RAISE EXCEPTION
                'Refusing to drop non-empty backup table bn.% (% rows); archive or remove it before full rollback',
                tbl, n_rows;
        END IF;
        EXECUTE format('DROP TABLE bn.%I', tbl);
    END LOOP;
END $$;

DROP TABLE IF EXISTS bn.live_pick_watches;
DROP TABLE IF EXISTS bn.cycle_report_groups;
DROP TABLE IF EXISTS bn.live_pick_symbol_state;
DROP TABLE IF EXISTS bn.live_pick_checks;
DROP TABLE IF EXISTS bn.live_picks;
DROP TABLE IF EXISTS bn.live_pick_scans;

COMMIT;

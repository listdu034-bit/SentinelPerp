-- Rollback for scripts/migrate_live_picks.sql.
-- Deploy rollback order: roll back application code first, then run this script.

BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn.live_pick_symbol_state;
DROP TABLE IF EXISTS bn.live_pick_checks;
DROP TABLE IF EXISTS bn.live_picks;
DROP TABLE IF EXISTS bn.live_pick_scans;

COMMIT;

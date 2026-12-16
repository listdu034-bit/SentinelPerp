-- Roll back coin_picks and coin_pick_runs tables.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS coin_picks;
DROP TABLE IF EXISTS coin_pick_runs;

COMMIT;

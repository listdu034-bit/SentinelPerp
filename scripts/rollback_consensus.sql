BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS consensus_conditions;
DROP TABLE IF EXISTS consensus_runs;

COMMIT;

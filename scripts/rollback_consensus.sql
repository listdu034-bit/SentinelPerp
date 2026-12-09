BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS consensus_signals;
DROP TABLE IF EXISTS consensus_scans;
DROP TABLE IF EXISTS consensus_conditions;
DROP TABLE IF EXISTS consensus_runs;

COMMIT;

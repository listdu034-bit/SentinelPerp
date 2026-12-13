BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS phase_cycles;
COMMIT;

-- Roll back cycle_type_events table.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS cycle_type_events;

COMMIT;

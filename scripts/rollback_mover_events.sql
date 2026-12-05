-- Drops permanent mover cycles and the engine watermark.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS mover_events;
DROP TABLE IF EXISTS mover_engine_state;
COMMIT;

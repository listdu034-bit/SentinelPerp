-- Drops feed episode history only. No other table is touched.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS feed_episodes;
COMMIT;

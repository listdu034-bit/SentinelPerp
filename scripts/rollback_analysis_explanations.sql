-- Stop explanation workers before rollback; archived explanations are discarded.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS analysis_explanations;
COMMIT;

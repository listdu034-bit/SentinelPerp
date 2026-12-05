-- Stop case-analysis workers before rollback; stored narratives are discarded.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS library_case_analyses;
DROP TABLE IF EXISTS library_case_digests;
COMMIT;

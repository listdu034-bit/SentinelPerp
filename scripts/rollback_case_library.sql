-- Destructive: drops permanent case snapshots and metadata.
BEGIN;
DROP TABLE IF EXISTS library_case_minutes;
DROP TABLE IF EXISTS library_cases;
DROP FUNCTION IF EXISTS library_case_tags_valid(TEXT[]);
COMMIT;

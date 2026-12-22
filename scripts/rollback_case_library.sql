-- Destructive: drops permanent case snapshots and metadata.
-- Run rollback_case_analysis.sql first. Digests and narratives reference
-- library_cases, and this script does not cascade into them.
BEGIN;
DROP TABLE IF EXISTS library_case_minutes;
DROP TABLE IF EXISTS library_cases;
DROP FUNCTION IF EXISTS library_case_tags_valid(TEXT[]);
COMMIT;

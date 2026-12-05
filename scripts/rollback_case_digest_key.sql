-- Drops the digest lookup key. Stored narratives stay.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP INDEX IF EXISTS idx_library_case_digests_case_key;
ALTER TABLE library_case_digests DROP COLUMN IF EXISTS digest_key;
COMMIT;

-- Lookup key for a stored digest. Null on rows written before this column.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE library_case_digests
    ADD COLUMN IF NOT EXISTS digest_key TEXT;
CREATE INDEX IF NOT EXISTS idx_library_case_digests_case_key
    ON library_case_digests (case_id, digest_key);
COMMIT;

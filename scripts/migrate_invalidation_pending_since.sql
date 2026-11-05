-- Additive, metadata-only on PostgreSQL 15. Old code can continue inserting:
-- the default records queue insertion time, never the age of the source minute.
ALTER TABLE feature_invalidations
    ADD COLUMN IF NOT EXISTS pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;

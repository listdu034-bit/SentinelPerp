-- Stop the old API before applying: its SELECT * model rejects the new fields.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    ADD COLUMN IF NOT EXISTS mark_close DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS index_close DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_mark_index_bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_status TEXT;
-- Exact-minute queue: a merged range must not sweep pre-step NULL feature rows.
CREATE TABLE IF NOT EXISTS basis_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);
COMMIT;

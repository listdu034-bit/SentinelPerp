-- Exact-minute queue for late liquidations. Scattered minutes must not merge
-- into one multi-hour feature_invalidations range.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS liquidation_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);
COMMIT;

-- Apply before deploying the collector/API. Also included in fresh init_db.sql.
-- A generation prevents acknowledging a range extended by concurrent ingestion.
CREATE TABLE IF NOT EXISTS feature_invalidations (
    symbol TEXT PRIMARY KEY,
    first_minute TIMESTAMPTZ NOT NULL,
    last_minute TIMESTAMPTZ NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

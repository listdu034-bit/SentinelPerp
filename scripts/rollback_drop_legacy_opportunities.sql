-- Recreate the embedding scanner table exactly as migrate_m2.sql defined it.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS opportunities (
    symbol TEXT PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    stage TEXT NOT NULL,
    similarity DOUBLE PRECISION NOT NULL,
    confidence DOUBLE PRECISION NOT NULL,
    historical_success_rate DOUBLE PRECISION,
    labeled_cases INTEGER NOT NULL,
    matches JSONB NOT NULL
);
COMMIT;

-- Immutable rule inputs and their versioned explanations; no historical backfill.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS analysis_explanations (
    id UUID PRIMARY KEY,
    symbol TEXT NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    rules_version TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','running','completed','failed')),
    input JSONB NOT NULL,
    result JSONB,
    error TEXT,
    owner_id UUID,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(symbol, time, fingerprint, prompt_version, provider, model)
);
CREATE INDEX IF NOT EXISTS idx_analysis_explanations_created
    ON analysis_explanations(created_at DESC);
COMMIT;

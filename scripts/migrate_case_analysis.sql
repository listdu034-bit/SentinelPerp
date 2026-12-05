-- Stored case digests and leased AI narratives. Digests are deterministic;
-- the narrative text is the only model output.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS library_case_digests (
    case_id UUID NOT NULL REFERENCES library_cases(id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    digest_key TEXT NOT NULL,
    tags_version TEXT NOT NULL,
    digest JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (case_id, fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_library_case_digests_case_key
    ON library_case_digests (case_id, digest_key);
CREATE TABLE IF NOT EXISTS library_case_analyses (
    id UUID PRIMARY KEY,
    case_id UUID NOT NULL REFERENCES library_cases(id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'running', 'completed', 'failed')
    ),
    input JSONB NOT NULL,
    result JSONB,
    error_kind TEXT CHECK (
        error_kind IS NULL OR error_kind IN (
            'timeout', 'provider_error', 'invalid_json', 'schema',
            'invalid_evidence'
        )
    ),
    error TEXT,
    owner_id UUID,
    lease_expires_at TIMESTAMPTZ,
    duration_ms INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (case_id, fingerprint, prompt_version, provider, model)
);
CREATE INDEX IF NOT EXISTS idx_library_case_analyses_case_created
    ON library_case_analyses (case_id, created_at DESC);
COMMIT;

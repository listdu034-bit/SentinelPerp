-- Consensus extraction runs and the conditions they produced.
-- A completed run becomes current; older runs stay for history.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS consensus_runs (
    id UUID PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    error_kind TEXT,
    error TEXT,
    provider TEXT,
    model TEXT,
    prompt_version TEXT,
    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'daily')),
    case_ids UUID[] NOT NULL DEFAULT '{}',
    skipped_cases JSONB NOT NULL DEFAULT '{}',
    input JSONB,
    result JSONB,
    duration_ms INTEGER,
    is_current BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_consensus_runs_one_current
    ON consensus_runs (is_current)
    WHERE is_current;

CREATE INDEX IF NOT EXISTS idx_consensus_runs_active
    ON consensus_runs (status)
    WHERE status IN ('pending', 'running');

CREATE TABLE IF NOT EXISTS consensus_conditions (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 12),
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    clauses JSONB NOT NULL,
    rationale TEXT NOT NULL CHECK (char_length(rationale) BETWEEN 1 AND 120),
    support_count INTEGER NOT NULL DEFAULT 0 CHECK (support_count >= 0),
    support_total INTEGER NOT NULL DEFAULT 0 CHECK (support_total >= 0),
    support_case_ids UUID[] NOT NULL DEFAULT '{}',
    stats JSONB,
    verdict TEXT,
    unstable BOOLEAN NOT NULL DEFAULT FALSE,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    enabled_by_user BOOLEAN NOT NULL DEFAULT FALSE,
    stats_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, ordinal)
);

COMMIT;

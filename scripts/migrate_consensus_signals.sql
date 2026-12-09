-- Hourly scan of the current consensus conditions and what each hit did next.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS consensus_scans (
    hour TIMESTAMPTZ NOT NULL,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    scanned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    conditions INTEGER NOT NULL,
    hits INTEGER NOT NULL,
    backfill BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (run_id, hour)
);

CREATE INDEX IF NOT EXISTS idx_consensus_scans_hour
    ON consensus_scans (hour);

CREATE TABLE IF NOT EXISTS consensus_signals (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    condition_id UUID NOT NULL REFERENCES consensus_conditions (id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    enabled BOOLEAN NOT NULL,
    actual JSONB NOT NULL,
    episode_start BOOLEAN NOT NULL,
    streak_hours INTEGER NOT NULL CHECK (streak_hours >= 1),
    backfill BOOLEAN NOT NULL DEFAULT FALSE,
    max_up DOUBLE PRECISION,
    max_down DOUBLE PRECISION,
    up20 BOOLEAN,
    down20 BOOLEAN,
    outcome_at TIMESTAMPTZ,
    PRIMARY KEY (condition_id, symbol, hour)
);

CREATE INDEX IF NOT EXISTS idx_consensus_signals_hour
    ON consensus_signals (hour);

CREATE INDEX IF NOT EXISTS idx_consensus_signals_pending
    ON consensus_signals (hour)
    WHERE outcome_at IS NULL;

COMMIT;

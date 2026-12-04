-- One row per finished feed lag or stall. Old collectors ignore the table.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS feed_episodes (
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('lag', 'stall')),
    process TEXT NOT NULL,
    label TEXT NOT NULL,
    channels TEXT[] NOT NULL,
    duration_seconds DOUBLE PRECISION NOT NULL,
    max_lag_seconds DOUBLE PRECISION NULL,
    frames INTEGER NULL,
    catchup_frames INTEGER NULL,
    symbols_sample TEXT[] NULL,
    first_symbol TEXT NULL,
    reason TEXT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (started_at, process, label, kind)
);
SELECT create_hypertable('feed_episodes', 'started_at',
    chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_feed_episodes_process_started
    ON feed_episodes (process, started_at DESC);
SELECT add_retention_policy('feed_episodes', INTERVAL '180 days',
    if_not_exists => TRUE);
COMMIT;

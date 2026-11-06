-- Run before collector deployment; no triggers or raw-table rewrite.
CREATE TABLE IF NOT EXISTS trade_notional_1m (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    signed_notional NUMERIC NOT NULL,
    trade_count BIGINT NOT NULL,
    PRIMARY KEY (symbol, time)
);
SELECT create_hypertable('trade_notional_1m', 'time',
    chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE,
    create_default_indexes => FALSE);
SELECT add_retention_policy('trade_notional_1m', INTERVAL '7 days', if_not_exists => TRUE);
CREATE TABLE IF NOT EXISTS cvd_rollup_ready (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    ready_from TIMESTAMPTZ NOT NULL
);
-- Bounded resumable job metadata (two days in normal deployment).
CREATE TABLE IF NOT EXISTS cvd_backfill_days (
    day TIMESTAMPTZ PRIMARY KEY,
    completed BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS cvd_backfill_progress (
    day TIMESTAMPTZ NOT NULL REFERENCES cvd_backfill_days(day) ON DELETE CASCADE,
    symbol TEXT NOT NULL,
    next_time TIMESTAMPTZ NOT NULL,
    slice_minutes INTEGER NOT NULL DEFAULT 2,
    PRIMARY KEY (day,symbol)
);

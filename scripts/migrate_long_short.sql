-- One raw table for both account-count endpoints; no feature columns.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS long_short_ratios (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    metric TEXT NOT NULL CHECK (metric IN ('all_accounts','top_accounts')),
    period TEXT NOT NULL CHECK (period='5m'),
    ratio NUMERIC NOT NULL CHECK (ratio > 0 AND ratio NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time,symbol,metric,period,receipt_timestamp)
);
SELECT create_hypertable('long_short_ratios','time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_long_short_latest ON long_short_ratios(symbol,metric,period,time DESC);
SELECT add_retention_policy('long_short_ratios',INTERVAL '7 days',if_not_exists => TRUE);
COMMIT;

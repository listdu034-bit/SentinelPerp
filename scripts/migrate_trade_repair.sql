-- Retained repair tombstones prevent delayed aggregated WS writes from
-- mixing with the canonical REST representation. No production migration here.
CREATE TABLE IF NOT EXISTS trade_repaired_minutes (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    PRIMARY KEY (time, symbol)
);
SELECT create_hypertable('trade_repaired_minutes', 'time',
    chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
SELECT add_retention_policy('trade_repaired_minutes', INTERVAL '7 days',
    if_not_exists => TRUE);

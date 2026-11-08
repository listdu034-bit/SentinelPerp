-- Additive migration; run before enabling the collector. No existing table rewrite.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS mark_index_candles (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time)),
    symbol TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('mark','index')),
    open NUMERIC NOT NULL CHECK (open > 0 AND open NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    high NUMERIC NOT NULL CHECK (high > 0 AND high NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    low NUMERIC NOT NULL CHECK (low > 0 AND low NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    close NUMERIC NOT NULL CHECK (close > 0 AND close NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    CHECK (low <= LEAST(open,close) AND high >= GREATEST(open,close)),
    PRIMARY KEY (time,symbol,source)
);
SELECT create_hypertable('mark_index_candles','time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_mark_index_candles_latest ON mark_index_candles(symbol,source,time DESC);
SELECT add_retention_policy('mark_index_candles',INTERVAL '7 days',if_not_exists => TRUE);
-- A durable claim emits one quality incident per revised key, including restarts.
CREATE TABLE IF NOT EXISTS mark_index_candle_revisions (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('mark','index')),
    PRIMARY KEY (time,symbol,source)
);
SELECT create_hypertable('mark_index_candle_revisions','time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
SELECT add_retention_policy('mark_index_candle_revisions',INTERVAL '7 days',if_not_exists => TRUE);
COMMIT;

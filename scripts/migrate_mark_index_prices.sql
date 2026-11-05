-- Safe to apply repeatedly before deploying the collector and API.
CREATE TABLE IF NOT EXISTS mark_index_prices (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time)),
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    mark_price NUMERIC NOT NULL CHECK (mark_price > 0),
    index_price NUMERIC CHECK (index_price > 0),
    mark_timestamp TIMESTAMPTZ NOT NULL,
    index_timestamp TIMESTAMPTZ,
    PRIMARY KEY (time, exchange, symbol)
);
SELECT create_hypertable('mark_index_prices', 'time',
    chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_mark_index_prices_symbol_time
    ON mark_index_prices (symbol, time DESC);
SELECT add_retention_policy('mark_index_prices', INTERVAL '7 days', if_not_exists => TRUE);

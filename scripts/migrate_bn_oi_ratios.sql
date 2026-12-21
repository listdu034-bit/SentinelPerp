-- Binance open interest (1m) and long/short ratios (5m) (decision 52 step S3).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn_open_interest (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    open_interest NUMERIC NOT NULL CHECK (
        open_interest >= 0
        AND open_interest NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    event_time TIMESTAMPTZ NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol)
);

SELECT public.create_hypertable(
    'bn_open_interest',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_open_interest_symbol_time
    ON bn_open_interest (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_open_interest',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn_ratios_5m (
    time TIMESTAMPTZ NOT NULL CHECK (
        time = date_trunc('minute', time, 'UTC')
        AND (extract(minute FROM time AT TIME ZONE 'UTC'))::int % 5 = 0
    ),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    metric TEXT NOT NULL CHECK (metric IN ('global_account', 'top_position')),
    ratio NUMERIC NOT NULL CHECK (
        ratio > 0 AND ratio NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    long_share NUMERIC NOT NULL CHECK (
        long_share >= 0
        AND long_share <= 1
        AND long_share NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
    ),
    short_share NUMERIC NOT NULL CHECK (
        short_share >= 0
        AND short_share <= 1
        AND short_share NOT IN (
            'NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric
        )
    ),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol, metric)
);

SELECT public.create_hypertable(
    'bn_ratios_5m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_ratios_5m_symbol_metric_time
    ON bn_ratios_5m (symbol, metric, time DESC);
SELECT public.add_retention_policy(
    'bn_ratios_5m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

COMMIT;

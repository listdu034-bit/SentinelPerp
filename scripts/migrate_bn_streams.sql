-- Binance raw stream tables and collector state (decision 52 step S2).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn_kline_1m (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    open NUMERIC NOT NULL CHECK (
        open > 0 AND open NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    high NUMERIC NOT NULL CHECK (
        high > 0 AND high NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    low NUMERIC NOT NULL CHECK (
        low > 0 AND low NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    close NUMERIC NOT NULL CHECK (
        close > 0 AND close NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    volume NUMERIC NOT NULL CHECK (
        volume >= 0 AND volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    quote_volume NUMERIC NOT NULL CHECK (
        quote_volume >= 0 AND quote_volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    trade_count BIGINT NOT NULL CHECK (trade_count >= 0),
    taker_buy_volume NUMERIC NOT NULL CHECK (
        taker_buy_volume >= 0
        AND taker_buy_volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    taker_buy_quote_volume NUMERIC NOT NULL CHECK (
        taker_buy_quote_volume >= 0
        AND taker_buy_quote_volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    source TEXT NOT NULL CHECK (source IN ('ws', 'rest')),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol),
    CHECK (
        low <= open
        AND low <= close
        AND high >= open
        AND high >= close
        AND low <= high
    ),
    CHECK (taker_buy_volume <= volume),
    CHECK (taker_buy_quote_volume <= quote_volume)
);

SELECT public.create_hypertable(
    'bn_kline_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_kline_1m_symbol_time
    ON bn_kline_1m (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_kline_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn_mark_1m (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    mark_price NUMERIC NOT NULL CHECK (
        mark_price > 0 AND mark_price NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    index_price NUMERIC CHECK (
        index_price IS NULL
        OR (
            index_price > 0
            AND index_price NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    funding_rate_est NUMERIC NOT NULL CHECK (
        funding_rate_est NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
    ),
    next_funding_time TIMESTAMPTZ NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol)
);

SELECT public.create_hypertable(
    'bn_mark_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_mark_1m_symbol_time
    ON bn_mark_1m (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_mark_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn_liquidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    quantity NUMERIC NOT NULL CHECK (
        quantity > 0 AND quantity NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    price NUMERIC NOT NULL CHECK (
        price > 0 AND price NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol, side, quantity, price)
);

SELECT public.create_hypertable(
    'bn_liquidations',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_liquidations_symbol_time
    ON bn_liquidations (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_liquidations',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

-- Permanent settled funding table (no hypertable, no retention).
CREATE TABLE IF NOT EXISTS bn_funding (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    funding_rate NUMERIC NOT NULL CHECK (
        funding_rate NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
    ),
    mark_price NUMERIC CHECK (
        mark_price IS NULL
        OR (
            mark_price > 0
            AND mark_price NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    rate_type TEXT NOT NULL CHECK (length(rate_type) > 0),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, symbol, rate_type)
);

CREATE INDEX IF NOT EXISTS idx_bn_funding_symbol_time
    ON bn_funding (symbol, time DESC);

CREATE TABLE IF NOT EXISTS bn_collector_state (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

COMMIT;

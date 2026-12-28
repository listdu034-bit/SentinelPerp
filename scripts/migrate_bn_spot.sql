-- Binance spot pair mapping and permanent 1m spot klines (decision 89 step S1).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS public.bn_spot_pairs (
    perp_symbol TEXT PRIMARY KEY CHECK (perp_symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    spot_symbol TEXT NOT NULL CHECK (length(spot_symbol) > 0),
    multiplier INTEGER NOT NULL DEFAULT 1 CHECK (multiplier > 0),
    source TEXT NOT NULL CHECK (
        source IN ('constituents', 'exact', 'multiplier', 'reviewed_alias')
    ),
    status TEXT NOT NULL CHECK (
        status IN ('VALID', 'REJECTED', 'DELISTED')
    ),
    first_kline_at TIMESTAMPTZ,
    delisted_at TIMESTAMPTZ,
    validated_at TIMESTAMPTZ,
    last_check JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bn_spot_pairs_status
    ON public.bn_spot_pairs (status);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bn_spot_pairs_valid_spot
    ON public.bn_spot_pairs (spot_symbol)
    WHERE status = 'VALID';

-- Permanent 1m spot klines (hypertable like bn_kline_1m; NO retention policy).
CREATE TABLE IF NOT EXISTS public.bn_spot_kline_1m (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    spot_symbol TEXT NOT NULL CHECK (length(spot_symbol) > 0),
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
    quote_volume NUMERIC NOT NULL CHECK (
        quote_volume >= 0
        AND quote_volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    trades BIGINT NOT NULL CHECK (trades >= 0),
    taker_buy_quote_volume NUMERIC NOT NULL CHECK (
        taker_buy_quote_volume >= 0
        AND taker_buy_quote_volume NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    received_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (symbol, time),
    CHECK (
        low <= open
        AND low <= close
        AND high >= open
        AND high >= close
        AND low <= high
    ),
    CHECK (taker_buy_quote_volume <= quote_volume)
);

SELECT public.create_hypertable(
    'public.bn_spot_kline_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_bn_spot_kline_1m_time
    ON public.bn_spot_kline_1m (time DESC);

COMMIT;

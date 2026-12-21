-- Binance symbol catalog and tier change history (decision 52 step S1).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn_symbols (
    symbol TEXT PRIMARY KEY CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    binance_symbol TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'inactive')),
    exchange_status TEXT NOT NULL,
    onboard_at TIMESTAMPTZ,
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL,
    inactive_at TIMESTAMPTZ,
    tick_size NUMERIC,
    step_size NUMERIC,
    min_qty NUMERIC,
    min_notional NUMERIC,
    funding_interval_hours INTEGER,
    funding_cap NUMERIC,
    funding_floor NUMERIC,
    quote_volume_24h NUMERIC,
    ratio_tier TEXT NOT NULL CHECK (ratio_tier IN ('fast', 'slow')),
    tier_since TIMESTAMPTZ NOT NULL,
    okx_symbol TEXT,
    okx_price_mult INTEGER,
    okx_checked_at TIMESTAMPTZ,
    okx_price_diff_bps DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bn_symbols_status_tier
    ON bn_symbols (status, ratio_tier);

CREATE INDEX IF NOT EXISTS idx_bn_symbols_okx_symbol
    ON bn_symbols (okx_symbol)
    WHERE okx_symbol IS NOT NULL;

CREATE TABLE IF NOT EXISTS bn_symbol_tier_changes (
    symbol TEXT NOT NULL REFERENCES bn_symbols(symbol),
    changed_at TIMESTAMPTZ NOT NULL,
    tier TEXT NOT NULL CHECK (tier IN ('fast', 'slow')),
    rank INTEGER,
    quote_volume_24h NUMERIC,
    PRIMARY KEY (symbol, changed_at)
);

CREATE INDEX IF NOT EXISTS idx_bn_symbol_tier_changes_changed_at
    ON bn_symbol_tier_changes (changed_at DESC);

COMMIT;

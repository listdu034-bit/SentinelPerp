-- Permanent hourly aggregates of market_features_1m. Plain table: minute rows
-- expire, these stay. hour is the UTC start of [hour, hour + 1 hour).
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS feature_hourly (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    open DOUBLE PRECISION,
    close DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    volume_usd DOUBLE PRECISION,
    trade_volume_usd DOUBLE PRECISION,
    delta_usd DOUBLE PRECISION,
    oi_usd DOUBLE PRECISION,
    funding_avg DOUBLE PRECISION,
    funding_last DOUBLE PRECISION,
    basis_avg DOUBLE PRECISION,
    obi_10bps_avg DOUBLE PRECISION,
    long_liq_usd DOUBLE PRECISION NOT NULL,
    short_liq_usd DOUBLE PRECISION NOT NULL,
    liq_count BIGINT,
    account_ls_last DOUBLE PRECISION,
    top_account_ls_last DOUBLE PRECISION,
    minutes INTEGER NOT NULL,
    final_minutes INTEGER NOT NULL,
    trade_minutes INTEGER NOT NULL,
    oi_minutes INTEGER NOT NULL,
    funding_minutes INTEGER NOT NULL,
    basis_minutes INTEGER NOT NULL,
    obi_minutes INTEGER NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (hour, symbol)
);
CREATE INDEX IF NOT EXISTS idx_feature_hourly_symbol_hour
    ON feature_hourly (symbol, hour);
COMMIT;

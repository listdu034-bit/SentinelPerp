-- Restore exactly the definitions/policies/indexes from migrate_m2.sql at
-- 145889d. WITH NO DATA: no automatic historical refresh during rollback.
-- After COMMIT, refresh one UTC day per CALL, outside any transaction;
-- only the range still in market_features_1m can be rebuilt. See
-- docs/FEATURE_AGGREGATES.md for the manual psql procedure.
BEGIN;
CREATE MATERIALIZED VIEW IF NOT EXISTS market_features_5m
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '5 minutes', time) AS time, symbol,
    first(price_open,time) AS price_open, max(price_high) AS price_high,
    min(price_low) AS price_low, last(price_close,time) AS price_close,
    sum(volume) AS volume, sum(volume_usd) AS volume_usd,
    sum(delta_usd) AS delta_usd, last(cvd,time) AS cvd,
    last(oi,time) AS oi, last(funding_rate,time) AS funding_rate,
    avg(obi) AS obi, sum(long_liq_usd) AS long_liq_usd,
    sum(short_liq_usd) AS short_liq_usd, min(quality) AS quality
FROM market_features_1m
GROUP BY time_bucket(INTERVAL '5 minutes', time), symbol WITH NO DATA;
SELECT add_continuous_aggregate_policy('market_features_5m',
    start_offset => INTERVAL '59 days', end_offset => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_features_5m_symbol_time ON market_features_5m(symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS market_features_1h
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS time, symbol,
    first(price_open,time) AS price_open, max(price_high) AS price_high,
    min(price_low) AS price_low, last(price_close,time) AS price_close,
    sum(volume) AS volume, sum(volume_usd) AS volume_usd,
    sum(delta_usd) AS delta_usd, last(cvd,time) AS cvd,
    last(oi,time) AS oi, last(funding_rate,time) AS funding_rate,
    avg(obi) AS obi, sum(long_liq_usd) AS long_liq_usd,
    sum(short_liq_usd) AS short_liq_usd, min(quality) AS quality
FROM market_features_1m
GROUP BY time_bucket(INTERVAL '1 hour', time), symbol WITH NO DATA;
SELECT add_continuous_aggregate_policy('market_features_1h',
    start_offset => INTERVAL '59 days', end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_features_1h_symbol_time ON market_features_1h(symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS market_features_1d
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', time) AS time, symbol,
    first(price_open,time) AS price_open, max(price_high) AS price_high,
    min(price_low) AS price_low, last(price_close,time) AS price_close,
    sum(volume) AS volume, sum(volume_usd) AS volume_usd,
    sum(delta_usd) AS delta_usd, last(cvd,time) AS cvd,
    last(oi,time) AS oi, last(funding_rate,time) AS funding_rate,
    avg(obi) AS obi, sum(long_liq_usd) AS long_liq_usd,
    sum(short_liq_usd) AS short_liq_usd, min(quality) AS quality
FROM market_features_1m
GROUP BY time_bucket(INTERVAL '1 day', time), symbol WITH NO DATA;
SELECT add_continuous_aggregate_policy('market_features_1d',
    start_offset => INTERVAL '59 days', end_offset => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_features_1d_symbol_time ON market_features_1d(symbol, time DESC);

COMMIT;

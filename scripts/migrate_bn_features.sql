-- Binance minute and hourly features in schema bn (decision 52 step S5).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

-- Copy columns, defaults, NOT NULL, CHECKs, PK, and indexes only (no triggers,
-- continuous aggregates, Timescale jobs, or storage/compression attributes).
CREATE TABLE IF NOT EXISTS bn.market_features_1m (
    LIKE public.market_features_1m
    INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES
);

ALTER TABLE bn.market_features_1m
    ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'live',
    ADD COLUMN IF NOT EXISTS funding_interval_hours INTEGER;

SELECT public.create_hypertable(
    'bn.market_features_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

ALTER TABLE bn.market_features_1m SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol',
    timescaledb.compress_orderby = 'time DESC'
);

SELECT public.add_compression_policy(
    'bn.market_features_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

SELECT public.add_retention_policy(
    'bn.market_features_1m',
    INTERVAL '180 days',
    if_not_exists => TRUE
);

-- Permanent hourly aggregates of bn.market_features_1m (plain table, no retention).
CREATE TABLE IF NOT EXISTS bn.feature_hourly (
    LIKE public.feature_hourly
    INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Partial index for late REST kline watermark scans without full table scans.
CREATE INDEX IF NOT EXISTS idx_bn_kline_1m_rest_receipt
    ON public.bn_kline_1m (receipt_timestamp)
    WHERE source = 'rest';

COMMIT;

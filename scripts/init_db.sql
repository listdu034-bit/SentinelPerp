-- P0 only. L4 feature schemas/calculators are delivered in M1 phase 2.
-- All unique constraints include the hypertable partition column.
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS trades (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    trade_id TEXT NOT NULL, trade_count INTEGER NOT NULL DEFAULT 1 CHECK (trade_count > 0), price NUMERIC NOT NULL CHECK (price > 0), quantity NUMERIC NOT NULL CHECK (quantity > 0), side TEXT NOT NULL CHECK (side IN ('buy','sell')), PRIMARY KEY (time, exchange, symbol, trade_id)
);

CREATE TABLE IF NOT EXISTS candles (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    interval TEXT NOT NULL, open NUMERIC NOT NULL CHECK (open > 0), high NUMERIC NOT NULL, low NUMERIC NOT NULL CHECK (low > 0), close NUMERIC NOT NULL CHECK (close > 0), volume NUMERIC NOT NULL CHECK (volume >= 0), CHECK (low <= LEAST(open,close) AND high >= GREATEST(open,close)), PRIMARY KEY (time, exchange, symbol, interval)
);

CREATE TABLE IF NOT EXISTS funding_rates (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    funding_rate NUMERIC NOT NULL, next_funding_time TIMESTAMPTZ, PRIMARY KEY (time, exchange, symbol)
);

CREATE TABLE IF NOT EXISTS open_interest (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    open_interest NUMERIC NOT NULL CHECK (open_interest >= 0), PRIMARY KEY (time, exchange, symbol)
);

CREATE TABLE IF NOT EXISTS liquidations (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    liquidation_id TEXT NOT NULL, side TEXT NOT NULL CHECK (side IN ('buy','sell')), quantity NUMERIC NOT NULL CHECK (quantity > 0), price NUMERIC NOT NULL CHECK (price > 0), PRIMARY KEY (time, exchange, symbol, liquidation_id)
);

CREATE TABLE IF NOT EXISTS orderbook_snapshots (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'OKX',
    symbol TEXT NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    book_timestamp TIMESTAMPTZ,
    bids JSONB NOT NULL, asks JSONB NOT NULL,
    mid NUMERIC,
    bid_qty_px_5bps NUMERIC,
    bid_qty_px_10bps NUMERIC,
    bid_qty_px_25bps NUMERIC,
    ask_qty_px_5bps NUMERIC,
    ask_qty_px_10bps NUMERIC,
    ask_qty_px_25bps NUMERIC,
    bid_covered_bps NUMERIC,
    ask_covered_bps NUMERIC,
    bid_exhausted BOOLEAN,
    ask_exhausted BOOLEAN,
    depth_source TEXT,
    PRIMARY KEY (time, exchange, symbol)
);

CREATE TABLE IF NOT EXISTS quality_logs (
    time TIMESTAMPTZ NOT NULL,
    event_id UUID NOT NULL,
    data_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    issue_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    details JSONB NOT NULL,
    PRIMARY KEY (time, event_id)
);
SELECT create_hypertable('trades', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, time DESC);
SELECT add_retention_policy('trades', INTERVAL '7 days', if_not_exists => TRUE);
SELECT create_hypertable('candles', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_candles_symbol_time ON candles (symbol, time DESC);
SELECT add_retention_policy('candles', INTERVAL '7 days', if_not_exists => TRUE);
SELECT create_hypertable('funding_rates', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_funding_rates_symbol_time ON funding_rates (symbol, time DESC);
SELECT add_retention_policy('funding_rates', INTERVAL '7 days', if_not_exists => TRUE);
SELECT create_hypertable('open_interest', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_open_interest_symbol_time ON open_interest (symbol, time DESC);
SELECT add_retention_policy('open_interest', INTERVAL '7 days', if_not_exists => TRUE);
CREATE UNIQUE INDEX IF NOT EXISTS idx_liquidations_observation_unique
    ON liquidations (time, exchange, symbol, side, quantity, price);
SELECT create_hypertable('liquidations', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_liquidations_symbol_time ON liquidations (symbol, time DESC);
SELECT add_retention_policy('liquidations', INTERVAL '7 days', if_not_exists => TRUE);
SELECT create_hypertable('orderbook_snapshots', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_orderbook_snapshots_symbol_time ON orderbook_snapshots (symbol, time DESC);
SELECT add_retention_policy('orderbook_snapshots', INTERVAL '7 days', if_not_exists => TRUE);
SELECT create_hypertable('quality_logs', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_quality_logs_symbol_time ON quality_logs (symbol, time DESC);
SELECT add_retention_policy('quality_logs', INTERVAL '7 days', if_not_exists => TRUE);

-- Refresh windows stay strictly inside raw retention. Never refresh deleted
-- source ranges: doing so would erase the older materialized history.
-- Aggregate directly from raw 1m candles to avoid hierarchical refresh races.

CREATE MATERIALIZED VIEW IF NOT EXISTS candles_5m
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '5 minutes', time) AS time,
    exchange, symbol, first(open,time) AS open, max(high) AS high,
    min(low) AS low, last(close,time) AS close, sum(volume) AS volume
FROM candles WHERE interval = '1m'
GROUP BY time_bucket(INTERVAL '5 minutes', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('candles_5m',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('candles_5m', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_candles_5m_symbol_time ON candles_5m (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS candles_1h
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS time,
    exchange, symbol, first(open,time) AS open, max(high) AS high,
    min(low) AS low, last(close,time) AS close, sum(volume) AS volume
FROM candles WHERE interval = '1m'
GROUP BY time_bucket(INTERVAL '1 hour', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('candles_1h',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('candles_1h', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_candles_1h_symbol_time ON candles_1h (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS candles_1d
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', time) AS time,
    exchange, symbol, first(open,time) AS open, max(high) AS high,
    min(low) AS low, last(close,time) AS close, sum(volume) AS volume
FROM candles WHERE interval = '1m'
GROUP BY time_bucket(INTERVAL '1 day', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('candles_1d',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('candles_1d', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_candles_1d_symbol_time ON candles_1d (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS trades_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS time,
    exchange, symbol, sum(trade_count) AS trade_count, count(*) AS message_count, sum(quantity) AS quantity,
    first(price,time) AS open, max(price) AS high, min(price) AS low,
    last(price,time) AS close,
    sum(CASE WHEN side='buy' THEN quantity ELSE 0 END) AS buy_quantity,
    sum(CASE WHEN side='sell' THEN quantity ELSE 0 END) AS sell_quantity
FROM trades 
GROUP BY time_bucket(INTERVAL '1 hour', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('trades_hourly',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('trades_hourly', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_trades_hourly_symbol_time ON trades_hourly (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS time,
    exchange, symbol, last(bids,time) AS bids, last(asks,time) AS asks
FROM orderbook_snapshots 
GROUP BY time_bucket(INTERVAL '1 hour', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('orderbook_hourly',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('orderbook_hourly', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_orderbook_hourly_symbol_time ON orderbook_hourly (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS oi_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', time) AS time,
    exchange, symbol, first(open_interest,time) AS open, max(open_interest) AS high, min(open_interest) AS low, last(open_interest,time) AS close
FROM open_interest 
GROUP BY time_bucket(INTERVAL '1 day', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('oi_daily',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('oi_daily', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_oi_daily_symbol_time ON oi_daily (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS funding_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', time) AS time,
    exchange, symbol, avg(funding_rate) AS average, min(funding_rate) AS low, max(funding_rate) AS high
FROM funding_rates 
GROUP BY time_bucket(INTERVAL '1 day', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('funding_daily',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('funding_daily', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_funding_daily_symbol_time ON funding_daily (symbol, time DESC);

CREATE MATERIALIZED VIEW IF NOT EXISTS liquidations_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', time) AS time,
    exchange, symbol, count(*) AS count, sum(quantity) AS quantity, sum(CASE WHEN side='buy' THEN quantity ELSE 0 END) AS buy_quantity, sum(CASE WHEN side='sell' THEN quantity ELSE 0 END) AS sell_quantity
FROM liquidations 
GROUP BY time_bucket(INTERVAL '1 day', time), exchange, symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('liquidations_daily',
    start_offset => INTERVAL '6 days', end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
SELECT add_retention_policy('liquidations_daily', INTERVAL '60 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_liquidations_daily_symbol_time ON liquidations_daily (symbol, time DESC);

-- Apply before deploying the collector/API. Also included in fresh init_db.sql.
-- A generation prevents acknowledging a range extended by concurrent ingestion.
CREATE TABLE IF NOT EXISTS feature_invalidations (
    symbol TEXT PRIMARY KEY,
    first_minute TIMESTAMPTZ NOT NULL,
    last_minute TIMESTAMPTZ NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Independent recent-priority lane; identical defaults, constraints and indexes.
CREATE TABLE IF NOT EXISTS feature_invalidations_recent
    (LIKE feature_invalidations INCLUDING ALL);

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
-- Run before collector deployment; no triggers or raw-table rewrite.
CREATE TABLE IF NOT EXISTS trade_notional_1m (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    signed_notional NUMERIC NOT NULL,
    trade_count BIGINT NOT NULL,
    PRIMARY KEY (symbol, time)
);
SELECT create_hypertable('trade_notional_1m', 'time',
    chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE,
    create_default_indexes => FALSE);
SELECT add_retention_policy('trade_notional_1m', INTERVAL '7 days', if_not_exists => TRUE);
CREATE TABLE IF NOT EXISTS cvd_rollup_ready (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    ready_from TIMESTAMPTZ NOT NULL
);
-- Bounded resumable job metadata (two days in normal deployment).
CREATE TABLE IF NOT EXISTS cvd_backfill_days (
    day TIMESTAMPTZ PRIMARY KEY,
    completed BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS cvd_backfill_progress (
    day TIMESTAMPTZ NOT NULL REFERENCES cvd_backfill_days(day) ON DELETE CASCADE,
    symbol TEXT NOT NULL,
    next_time TIMESTAMPTZ NOT NULL,
    slice_minutes INTEGER NOT NULL DEFAULT 2,
    PRIMARY KEY (day,symbol)
);

-- Only fresh/empty installations are complete without backfill. The production
-- entrypoint runs this file only when PGDATA is empty; the guard also makes
-- accidental reruns on populated databases safe.
INSERT INTO cvd_rollup_ready(singleton,ready_from)
SELECT true,'1970-01-01 00:00:00+00'::timestamptz WHERE NOT EXISTS (SELECT 1 FROM trades LIMIT 1)
ON CONFLICT DO NOTHING;

-- M2 is created by migrate_m2.sql on fresh installs; upgrade existing M2 metadata.
-- Nullable additions only: old rows mean not evaluated; no data rewrite/backfill.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE IF EXISTS market_features_1m
    ADD COLUMN IF NOT EXISTS trade_status TEXT,
    ADD COLUMN IF NOT EXISTS book_status TEXT,
    ADD COLUMN IF NOT EXISTS oi_status TEXT,
    ADD COLUMN IF NOT EXISTS funding_status TEXT,
    ADD COLUMN IF NOT EXISTS liq_status TEXT,
    ADD COLUMN IF NOT EXISTS oi_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS funding_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS book_time TIMESTAMPTZ;
COMMIT;

-- Raw observations for the account-count and top-trader position endpoints.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS long_short_ratios (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    metric TEXT NOT NULL CHECK (metric IN ('all_accounts','top_accounts','top_positions')),
    period TEXT NOT NULL CHECK (period='5m'),
    ratio NUMERIC NOT NULL CHECK (ratio > 0 AND ratio NOT IN ('NaN'::numeric,'Infinity'::numeric)),
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time,symbol,metric,period,receipt_timestamp)
);
SELECT create_hypertable('long_short_ratios','time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_long_short_latest ON long_short_ratios(symbol,metric,period,time DESC);
SELECT add_retention_policy('long_short_ratios',INTERVAL '7 days',if_not_exists => TRUE);
COMMIT;

-- M2 is created by migrate_m2.sql on fresh installations.
-- Nullable metadata only; historical NULL statuses mean not evaluated.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE IF EXISTS market_features_1m
    ADD COLUMN IF NOT EXISTS account_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_account_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS account_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_account_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS account_ls_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS top_account_ls_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS top_position_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_position_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_position_ls_time TIMESTAMPTZ;
COMMIT;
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

-- Stop the old API before applying: its SELECT * model rejects the new fields.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE IF EXISTS market_features_1m
    ADD COLUMN IF NOT EXISTS mark_close DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS index_close DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_mark_index_bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS basis_status TEXT;
-- Exact-minute queue: a merged range must not sweep pre-step NULL feature rows.
CREATE TABLE IF NOT EXISTS basis_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);
COMMIT;

-- Exact-minute queue for late liquidations. Scattered minutes must not merge
-- into one multi-hour feature_invalidations range.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS liquidation_feature_invalidations (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    pending_since TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (time,symbol)
);
COMMIT;

-- Stop old API and feature writer before applying the new feature schema.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE IF EXISTS market_features_1m
    ADD COLUMN IF NOT EXISTS bid_depth_10bps_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ask_depth_10bps_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_10bps DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS obi_10bps_status TEXT;
COMMIT;

-- Mirror migrate_cvd_invalidation.sql; no history migration.
CREATE TABLE IF NOT EXISTS feature_cvd_invalidations (
    symbol TEXT NOT NULL,
    day TIMESTAMPTZ NOT NULL,
    from_minute TIMESTAMPTZ NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (symbol,day),
    CHECK (day = date_trunc('day',day AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
    CHECK (from_minute >= day AND from_minute < day + INTERVAL '24 hours')
);
-- Mirror migrate_feature_status_1h.sql. As with earlier M2 upgrades, fresh
-- installations run migrate_m2.sql and then migrate_feature_status_1h.sql.
-- Skip when M2 is not installed yet.
DO $status_1h$
BEGIN
    IF to_regclass('market_features_1m') IS NOT NULL THEN
        EXECUTE $ddl$
CREATE MATERIALIZED VIEW IF NOT EXISTS market_features_status_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, symbol,
    count(*) AS present_minutes,
    bool_and(is_final IS TRUE) AS all_final,
    count(*) FILTER (WHERE trade_status = 'ZERO' OR (trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)) AS trade_valid_minutes,
    sum(delta_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS delta_usd,
    sum(volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS volume_usd,
    sum(buy_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS buy_volume_usd,
    sum(sell_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS sell_volume_usd,
    count(*) FILTER (WHERE liq_status = 'NONE_OBSERVED' OR (liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)) AS liq_valid_minutes,
    sum(long_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS long_liq_usd,
    sum(short_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS short_liq_usd
FROM market_features_1m
GROUP BY time_bucket(INTERVAL '1 hour', time), symbol
WITH NO DATA;
$ddl$;
        PERFORM add_continuous_aggregate_policy('market_features_status_1h',
            start_offset => INTERVAL '4 days', end_offset => INTERVAL '1 hour',
            schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
    END IF;
END
$status_1h$;

-- Mirror scripts/migrate_feed_episodes.sql.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS feed_episodes (
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('lag', 'stall')),
    process TEXT NOT NULL,
    label TEXT NOT NULL,
    channels TEXT[] NOT NULL,
    duration_seconds DOUBLE PRECISION NOT NULL,
    max_lag_seconds DOUBLE PRECISION NULL,
    frames INTEGER NULL,
    catchup_frames INTEGER NULL,
    symbols_sample TEXT[] NULL,
    first_symbol TEXT NULL,
    reason TEXT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (started_at, process, label, kind)
);
SELECT create_hypertable('feed_episodes', 'started_at',
    chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_feed_episodes_process_started
    ON feed_episodes (process, started_at DESC);
SELECT add_retention_policy('feed_episodes', INTERVAL '180 days',
    if_not_exists => TRUE);
COMMIT;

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

-- Demo trading settings and execution ledger.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS trade_bot_settings (
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    pct NUMERIC NOT NULL DEFAULT 0.10 CHECK (pct > 0 AND pct <= 0.25),
    max_positions INTEGER NOT NULL DEFAULT 5 CHECK (max_positions BETWEEN 1 AND 10),
    daily_loss_pct NUMERIC NOT NULL DEFAULT 0.03 CHECK (daily_loss_pct > 0 AND daily_loss_pct <= 0.2),
    stopped_reason TEXT,
    stopped_day DATE,
    last_run TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, env)
);

CREATE TABLE IF NOT EXISTS exchange_order_settings (
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    max_orders INTEGER NOT NULL CHECK (max_orders BETWEEN 1 AND 100),
    order_usdt NUMERIC NOT NULL CHECK (order_usdt > 0 AND order_usdt <= 1000000),
    leverage INTEGER NOT NULL CHECK (leverage BETWEEN 1 AND 125),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, env)
);

CREATE TABLE IF NOT EXISTS trade_bot_trades (
    id BIGSERIAL PRIMARY KEY,
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    signal_hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    condition_id UUID NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    cl_ord_id TEXT UNIQUE NOT NULL,
    account_uid TEXT,
    status TEXT NOT NULL CHECK (status IN ('skipped', 'pending', 'open', 'closed', 'failed')),
    skip_reason TEXT,
    size NUMERIC,
    ct_val NUMERIC,
    ref_px NUMERIC,
    entry_px NUMERIC,
    tp_px NUMERIC,
    sl_px NUMERIC,
    opened_at TIMESTAMPTZ,
    exit_px NUMERIC,
    closed_at TIMESTAMPTZ,
    exit_reason TEXT CHECK (exit_reason IN ('tp', 'sl', 'time', 'manual', 'liquidation', 'unknown')),
    close_requested_at TIMESTAMPTZ,
    close_confirmed_at TIMESTAMPTZ,
    missing_since TIMESTAMPTZ,
    pnl_usdt NUMERIC,
    fee_usdt NUMERIC,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (exchange, env, signal_hour, symbol, condition_id)
);

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_active
    ON trade_bot_trades (status) WHERE status IN ('pending', 'open');

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS trigger_kind TEXT CHECK (trigger_kind IN ('tp', 'sl')),
    ADD COLUMN IF NOT EXISTS trigger_px NUMERIC,
    ADD COLUMN IF NOT EXISTS funding_usdt NUMERIC,
    ADD COLUMN IF NOT EXISTS trigger_checked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS real_kind TEXT CHECK (real_kind IN ('tp', 'sl', 'time')),
    ADD COLUMN IF NOT EXISTS real_px NUMERIC,
    ADD COLUMN IF NOT EXISTS real_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS real_ret DOUBLE PRECISION;

-- Manual OKX trading settings and durable order intents.
CREATE TABLE IF NOT EXISTS manual_trade_settings (
    exchange TEXT NOT NULL,
    env TEXT NOT NULL CHECK (env IN ('demo', 'live')),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    stop_generation BIGINT NOT NULL DEFAULT 0,
    max_notional_usdt NUMERIC NOT NULL DEFAULT 20 CHECK (max_notional_usdt > 0),
    max_positions INTEGER NOT NULL DEFAULT 2 CHECK (max_positions > 0),
    max_leverage INTEGER NOT NULL DEFAULT 1 CHECK (max_leverage BETWEEN 1 AND 5),
    daily_loss_usdt NUMERIC NOT NULL DEFAULT 10 CHECK (daily_loss_usdt > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, env)
);

CREATE TABLE IF NOT EXISTS manual_trade_actions (
    id UUID PRIMARY KEY,
    exchange TEXT NOT NULL,
    env TEXT NOT NULL CHECK (env IN ('demo', 'live')),
    account_uid TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN (
        'place', 'amend', 'cancel', 'close', 'amend_tpsl', 'cancel_tpsl'
    )),
    symbol TEXT NOT NULL,
    request JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'preview', 'sending', 'ok', 'rejected', 'unknown', 'expired'
    )),
    cl_ord_id TEXT CHECK (cl_ord_id ~ '^[A-Za-z0-9]{1,32}$'),
    ord_id TEXT,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    sent_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_manual_trade_actions_audit
    ON manual_trade_actions (exchange, env, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_manual_trade_actions_sent
    ON manual_trade_actions (exchange, env, sent_at) WHERE sent_at IS NOT NULL;

COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE feature_hourly ADD COLUMN IF NOT EXISTS top_position_ls_last DOUBLE PRECISION;

COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';

-- Fresh installs create library_case_minutes from market_features_1m.
ALTER TABLE IF EXISTS library_case_minutes
    ADD COLUMN IF NOT EXISTS top_position_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_position_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_position_ls_time TIMESTAMPTZ;

COMMIT;

BEGIN;
CREATE TABLE IF NOT EXISTS library_cycles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('up', 'down')),
    kind TEXT NOT NULL CHECK (kind IN ('fast', 'multi')),
    status TEXT NOT NULL CHECK (status IN ('open', 'closed')),
    start_at TIMESTAMPTZ NOT NULL,
    start_price DOUBLE PRECISION,
    trigger_at TIMESTAMPTZ NOT NULL,
    extreme_at TIMESTAMPTZ NOT NULL,
    extreme_price DOUBLE PRECISION,
    end_at TIMESTAMPTZ,
    end_reason TEXT CHECK (end_reason IN ('retrace', 'stale')),
    base30 DOUBLE PRECISION,
    move_pct DOUBLE PRECISION,
    sources TEXT[] NOT NULL CHECK (sources <@ ARRAY['detector', 'legacy']::text[]),
    legacy_case_ids BIGINT[] NOT NULL DEFAULT '{}',
    linked_cycle_id BIGINT REFERENCES library_cycles(id) ON DELETE SET NULL,
    profile JSONB,
    minutes_missing BOOLEAN NOT NULL DEFAULT TRUE,
    evaluated_at TIMESTAMPTZ,
    copied_through TIMESTAMPTZ,
    snapshot_through TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'closed') = (end_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_one_open
    ON library_cycles (symbol, direction) WHERE status = 'open';
CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_detector_trigger
    ON library_cycles (symbol, direction, trigger_at) WHERE 'detector' = ANY(sources);
CREATE INDEX IF NOT EXISTS library_cycles_recent
    ON library_cycles (trigger_at DESC, id DESC);

-- Old case IDs are UUIDs. Keep a stable bigint reference and the original UUID.
CREATE TABLE IF NOT EXISTS library_cycle_legacy_cases (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    case_id UUID NOT NULL UNIQUE,
    cycle_id BIGINT NOT NULL REFERENCES library_cycles(id) ON DELETE CASCADE
);

DO $$
BEGIN
    IF to_regclass('market_features_1m') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS library_cycle_minutes (
            LIKE market_features_1m,
            cycle_id BIGINT NOT NULL REFERENCES library_cycles(id) ON DELETE CASCADE,
            PRIMARY KEY (cycle_id, symbol, time),
            CHECK (symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
        );
        CREATE TABLE IF NOT EXISTS library_reference_minutes (
            LIKE market_features_1m,
            PRIMARY KEY (symbol, time),
            CHECK (symbol IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
        );
    END IF;
END $$;
COMMIT;

BEGIN;

CREATE TABLE IF NOT EXISTS cycle_watch_squeeze (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    cycle_id BIGINT NOT NULL,
    symbol TEXT NOT NULL,
    on_at TIMESTAMPTZ NOT NULL,
    off_at TIMESTAMPTZ,
    funding_bps_on DOUBLE PRECISION NOT NULL,
    retail_ls_on DOUBLE PRECISION,
    basis_bps_on DOUBLE PRECISION,
    funding_bps_last DOUBLE PRECISION NOT NULL,
    retail_ls_last DOUBLE PRECISION,
    basis_bps_last DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (cycle_id, on_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_cycle_watch_squeeze_active
    ON cycle_watch_squeeze (cycle_id) WHERE off_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_cycle_watch_squeeze_symbol_active
    ON cycle_watch_squeeze (symbol) WHERE off_at IS NULL;

CREATE TABLE IF NOT EXISTS cycle_watch_rocket (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    cycle_id BIGINT NOT NULL UNIQUE,
    symbol TEXT NOT NULL,
    anchor_at TIMESTAMPTZ NOT NULL,
    fill_bar_time TIMESTAMPTZ,
    fill_at TIMESTAMPTZ,
    price DOUBLE PRECISION,
    start_at TIMESTAMPTZ NOT NULL,
    start_price DOUBLE PRECISION NOT NULL,
    running_high DOUBLE PRECISION NOT NULL,
    high_hour TIMESTAMPTZ NOT NULL,
    rise_pct DOUBLE PRECISION NOT NULL,
    hours_up DOUBLE PRECISION NOT NULL,
    base30 DOUBLE PRECISION NOT NULL,
    funding_bps DOUBLE PRECISION,
    retail_ls DOUBLE PRECISION,
    oi_change_pct DOUBLE PRECISION,
    blocked BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'filled', 'no_fill', 'scored', 'censored')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    x1_ret DOUBLE PRECISION,
    x1_exit_at TIMESTAMPTZ,
    x1_reason TEXT CHECK (x1_reason IN ('sl', 'time')),
    x1_censored BOOLEAN NOT NULL DEFAULT FALSE,
    x1_funding DOUBLE PRECISION,
    x1_funding_missing INTEGER,
    x2_ret DOUBLE PRECISION,
    x2_censored BOOLEAN NOT NULL DEFAULT FALSE,
    x2_funding DOUBLE PRECISION,
    x2_funding_missing INTEGER,
    max_up_72h DOUBLE PRECISION,
    max_down_72h DOUBLE PRECISION,
    rand_peers TEXT[],
    rand_x1_ret DOUBLE PRECISION,
    rand_x2_ret DOUBLE PRECISION,
    rand_forced INTEGER,
    scored_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_cycle_watch_rocket_anchor
    ON cycle_watch_rocket (anchor_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_cycle_watch_rocket_pending
    ON cycle_watch_rocket (anchor_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_cycle_watch_rocket_filled
    ON cycle_watch_rocket (fill_at) WHERE status = 'filled';

COMMIT;

-- Squeeze rule v2 (2026-12-15): split cycle_watch_squeeze by phase kind ('pump' | 'fall').
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_watch_squeeze
    ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'pump';
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_kind_check;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_kind_check
    CHECK (kind IN ('pump', 'fall'));

ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_on_at_key;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_kind_on_at_key;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_cycle_id_kind_on_at_key
    UNIQUE (cycle_id, kind, on_at);

DROP INDEX IF EXISTS idx_cycle_watch_squeeze_active;
CREATE UNIQUE INDEX idx_cycle_watch_squeeze_active
    ON cycle_watch_squeeze (cycle_id, kind) WHERE off_at IS NULL;

DROP INDEX IF EXISTS idx_cycle_watch_squeeze_symbol_active;
CREATE INDEX idx_cycle_watch_squeeze_symbol_active
    ON cycle_watch_squeeze (symbol, kind) WHERE off_at IS NULL;

COMMIT;

-- Squeeze types S1/S2/S3 (2026-12-16, decision 22): add causal squeeze_type and metrics.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_watch_squeeze
    ADD COLUMN IF NOT EXISTS squeeze_type TEXT,
    ADD COLUMN IF NOT EXISTS metrics JSONB;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_squeeze_type_check;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_squeeze_type_check
    CHECK (squeeze_type IN ('s1_slow', 's2_rocket', 's3_retail_long'));

COMMIT;

-- Live cycle rise/top types (2026-12-16, decision 24): paper event log & outcomes.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS cycle_type_events (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    cycle_id BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('rise', 'top')),
    type TEXT NOT NULL CHECK (type IN (
        's1_slow', 's2_rocket', 's3_retail_long', 's4_build',
        't1_blowoff', 't2_post_short', 't3_platform', 't4_long_crowd'
    )),
    first_at TIMESTAMPTZ NOT NULL,
    price_at DOUBLE PRECISION NOT NULL,
    ref_high DOUBLE PRECISION NOT NULL,
    ref_high_at TIMESTAMPTZ NOT NULL,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    cleared_at TIMESTAMPTZ,
    clear_reason TEXT CHECK (clear_reason IN ('new_high', 'broke', 'cycle_end')),
    entry_price DOUBLE PRECISION,
    ret_24h DOUBLE PRECISION,
    ret_72h DOUBLE PRECISION,
    max_drop_24h DOUBLE PRECISION,
    max_drop_72h DOUBLE PRECISION,
    new_high_72h BOOLEAN,
    censored BOOLEAN NOT NULL DEFAULT FALSE,
    filled_at TIMESTAMPTZ,
    UNIQUE (cycle_id, kind, type, ref_high_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_cycle_type_events_rise_uniq
    ON cycle_type_events (cycle_id, type)
    WHERE kind = 'rise';
CREATE INDEX IF NOT EXISTS idx_cycle_type_events_active
    ON cycle_type_events (symbol, kind)
    WHERE cleared_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_cycle_type_events_unfilled
    ON cycle_type_events (entry_bar_time, id)
    WHERE filled_at IS NULL;

COMMIT;

-- Demo bot Jev columns and constraints (decision 25).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS jev_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS jev_max_positions INTEGER NOT NULL DEFAULT 2;
ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 5);

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'consensus',
    ADD COLUMN IF NOT EXISTS decision_id BIGINT,
    ADD COLUMN IF NOT EXISTS exit_signal TEXT,
    ADD COLUMN IF NOT EXISTS exit_signal_at TIMESTAMPTZ;
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev'));
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN (
        'tp', 'sl', 'time', 'manual', 'liquidation', 'unknown', 'signal'
    ));
ALTER TABLE trade_bot_trades
    ALTER COLUMN condition_id DROP NOT NULL;

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_jev_cooldown
    ON trade_bot_trades (exchange, env, source, symbol, side, created_at DESC)
    WHERE source = 'jev';

COMMIT;

-- Forward paper short journal on cycle_type_events (2026-12-16, decision 27).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE cycle_type_events
    ADD COLUMN IF NOT EXISTS short_filled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS short_exit_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS short_exit_reason TEXT,
    ADD COLUMN IF NOT EXISTS short_gross DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_carry DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_censored BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS short_alt_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_e1b_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS short_e1b_reason TEXT;

ALTER TABLE cycle_type_events
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_exit_reason_check,
    DROP CONSTRAINT IF EXISTS cycle_type_events_short_e1b_reason_check;

ALTER TABLE cycle_type_events
    ADD CONSTRAINT cycle_type_events_short_exit_reason_check
    CHECK (short_exit_reason IN (
        'stop', 'time', 'censored', 'skipped_entry_ge_high', 'pre_deploy'
    )),
    ADD CONSTRAINT cycle_type_events_short_e1b_reason_check
    CHECK (short_e1b_reason IN (
        'stop', 'time', 'squeeze_exit', 'censored', 'skipped_entry_ge_high',
        'pre_deploy'
    ));

CREATE INDEX IF NOT EXISTS idx_cycle_type_events_short_unfilled
    ON cycle_type_events (entry_bar_time, id)
    WHERE short_filled_at IS NULL
      AND kind = 'top'
      AND type IN ('t4_long_crowd', 't2_post_short');

UPDATE cycle_type_events
SET short_filled_at = now(),
    short_exit_reason = 'pre_deploy'
WHERE short_filled_at IS NULL
  AND kind = 'top'
  AND type IN ('t4_long_crowd', 't2_post_short');

COMMIT;

-- Fall-phase shape labels (F1..F5) on completed library_cycles (decision 29).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_cycles
    ADD COLUMN IF NOT EXISTS fall_type TEXT,
    ADD COLUMN IF NOT EXISTS fall_type_basis TEXT,
    ADD COLUMN IF NOT EXISTS fall_metrics JSONB;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_fall_type_basis_check;

ALTER TABLE library_cycles
    ADD CONSTRAINT library_cycles_fall_type_check
    CHECK (fall_type IN (
        'f1_waterfall',
        'f2_stairstep',
        'f3_squeeze_bounce',
        'f4_sideways',
        'f5_other'
    )),
    ADD CONSTRAINT library_cycles_fall_type_basis_check
    CHECK (fall_type_basis IN ('full', 'price_only'));

CREATE INDEX IF NOT EXISTS idx_library_cycles_fall_type
    ON library_cycles (fall_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND fall_type IS NOT NULL;

COMMIT;

-- Hindsight rise/top labels (S1..S5, T1..T5) on completed library_cycles (decision 32).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE library_cycles
    ADD COLUMN IF NOT EXISTS rise_type TEXT,
    ADD COLUMN IF NOT EXISTS top_type TEXT,
    ADD COLUMN IF NOT EXISTS st_type_basis TEXT;

ALTER TABLE library_cycles
    DROP CONSTRAINT IF EXISTS library_cycles_rise_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_top_type_check,
    DROP CONSTRAINT IF EXISTS library_cycles_st_type_basis_check;

ALTER TABLE library_cycles
    ADD CONSTRAINT library_cycles_rise_type_check
    CHECK (rise_type IN (
        's1_slow',
        's2_rocket',
        's3_retail_long',
        's4_build',
        's5_other'
    )),
    ADD CONSTRAINT library_cycles_top_type_check
    CHECK (top_type IN (
        't1_blowoff',
        't2_post_short',
        't3_platform',
        't4_long_crowd',
        't5_other'
    )),
    ADD CONSTRAINT library_cycles_st_type_basis_check
    CHECK (st_type_basis IN ('full', 'insufficient'));

CREATE INDEX IF NOT EXISTS idx_library_cycles_rise_type
    ON library_cycles (rise_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND rise_type IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_library_cycles_top_type
    ON library_cycles (top_type, extreme_at DESC, id DESC)
    WHERE direction = 'up'
      AND status = 'complete'
      AND top_type IS NOT NULL;

COMMIT;

-- Causal case-anchor library and similarity shadow journal (decision 38, step 3).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS case_anchors (
    id BIGSERIAL PRIMARY KEY,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    symbol TEXT NOT NULL,
    cycle_id BIGINT NOT NULL,
    anchor_kind TEXT NOT NULL CHECK (
        (side = 'long' AND anchor_kind IN (
            'chk0', 'chk6', 'chk12', 'chk24', 'chk36', 'chk48'
        ))
        OR (side = 'short' AND anchor_kind = 'drop95')
    ),
    anchor_hour TIMESTAMPTZ NOT NULL,
    ref_high DOUBLE PRECISION,
    ref_high_at TIMESTAMPTZ,
    features JSONB NOT NULL DEFAULT '{}'::jsonb,
    entry_price DOUBLE PRECISION,
    label_net DOUBLE PRECISION,
    label_alt DOUBLE PRECISION,
    label_excess DOUBLE PRECISION,
    label_reason TEXT,
    label_basis TEXT CHECK (label_basis IN ('hourly_backfill', '1m_live')),
    matured_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_case_anchors_long_uniq
    ON case_anchors (cycle_id, anchor_kind)
    WHERE side = 'long';

CREATE UNIQUE INDEX IF NOT EXISTS idx_case_anchors_short_uniq
    ON case_anchors (cycle_id, ref_high_at)
    WHERE side = 'short';

CREATE INDEX IF NOT EXISTS idx_case_anchors_side_matured
    ON case_anchors (side, matured_at)
    WHERE matured_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_case_anchors_unlabeled
    ON case_anchors (anchor_hour, id)
    WHERE matured_at IS NULL AND label_reason IS NULL;

CREATE INDEX IF NOT EXISTS idx_case_anchors_cycle_id
    ON case_anchors (cycle_id);

CREATE TABLE IF NOT EXISTS case_signals (
    id BIGSERIAL PRIMARY KEY,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    query_hour TIMESTAMPTZ NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    symbol TEXT NOT NULL,
    cycle_id BIGINT,
    query_kind TEXT NOT NULL CHECK (
        query_kind IN ('anchor', 't4_candidate', 'long_candidate')
    ),
    ref TEXT NOT NULL,
    k INTEGER NOT NULL,
    pool_cycles INTEGER NOT NULL,
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    win_share DOUBLE PRECISION NOT NULL,
    mean_net DOUBLE PRECISION NOT NULL,
    mean_excess DOUBLE PRECISION NOT NULL,
    fire BOOLEAN NOT NULL,
    UNIQUE (query_kind, ref)
);

CREATE INDEX IF NOT EXISTS idx_case_signals_side_scored
    ON case_signals (side, query_kind, scored_at DESC);

CREATE INDEX IF NOT EXISTS idx_case_signals_cycle_id
    ON case_signals (cycle_id)
    WHERE cycle_id IS NOT NULL;

COMMIT;

-- Demo order_source setting and auto trade source constraint (decisions 39 & 40).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS order_source TEXT NOT NULL DEFAULT 'rule_top2';
ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_order_source_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_order_source_check
    CHECK (order_source IN ('rule_top2', 'jev'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev', 'rule_top2'));

DROP INDEX IF EXISTS idx_trade_bot_trades_jev_cooldown;
CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_jev_cooldown
    ON trade_bot_trades (exchange, env, symbol, side, created_at DESC)
    WHERE source IN ('jev', 'rule_top2');

COMMIT;

-- Live auto-trading settings and safety circuit-breaker state (default OFF).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS allow_long BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS allow_short BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS max_notional_usdt NUMERIC NOT NULL DEFAULT 100,
    ADD COLUMN IF NOT EXISTS consecutive_errors INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS armed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS disarmed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS disarm_reason TEXT;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_max_notional_usdt_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_max_notional_usdt_check
    CHECK (max_notional_usdt > 0 AND max_notional_usdt <= 100);

INSERT INTO trade_bot_settings (
    exchange, env, enabled, jev_enabled, pct, max_positions,
    jev_max_positions, daily_loss_pct, order_source,
    allow_long, allow_short, max_notional_usdt, consecutive_errors
)
VALUES (
    'okx', 'live', FALSE, FALSE, 0.05, 2,
    2, 0.03, 'rule_top2',
    FALSE, FALSE, 100, 0
)
ON CONFLICT (exchange, env) DO NOTHING;

COMMIT;

-- Selectable leverage (1x-3x isolated) for OKX live auto-trading.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS auto_leverage INTEGER NOT NULL DEFAULT 1;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_auto_leverage_check
    CHECK (auto_leverage BETWEEN 1 AND 20);

COMMIT;

-- Switch default auto order_source to Jev (decision 42).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ALTER COLUMN order_source SET DEFAULT 'jev';

UPDATE trade_bot_settings
SET order_source = 'jev',
    updated_at = now()
WHERE exchange = 'okx'
  AND env IN ('demo', 'live');

COMMIT;

-- Upgrade OKX live auto-trading to 5 equal-split positions and 1x-20x leverage (decision 45).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_auto_leverage_check
    CHECK (auto_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 5);

ALTER TABLE trade_bot_settings
    ALTER COLUMN jev_max_positions SET DEFAULT 5;

UPDATE trade_bot_settings
SET max_positions = 5,
    jev_max_positions = 5,
    updated_at = now()
WHERE exchange = 'okx'
  AND env = 'live';

COMMIT;

-- Separate long/short leverage and configurable live risk parameters (decision 47 step 3).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS long_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS short_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS cooldown_hours INTEGER NOT NULL DEFAULT 24;

UPDATE trade_bot_settings
SET long_leverage = COALESCE(long_leverage, auto_leverage, 1),
    short_leverage = COALESCE(short_leverage, auto_leverage, 1);

ALTER TABLE trade_bot_settings
    ALTER COLUMN long_leverage SET DEFAULT 1,
    ALTER COLUMN long_leverage SET NOT NULL,
    ALTER COLUMN short_leverage SET DEFAULT 1,
    ALTER COLUMN short_leverage SET NOT NULL;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_long_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_long_leverage_check
    CHECK (long_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_short_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_short_leverage_check
    CHECK (short_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_daily_loss_pct_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_daily_loss_pct_check
    CHECK (daily_loss_pct >= 0.01 AND daily_loss_pct <= 0.20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_cooldown_hours_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_cooldown_hours_check
    CHECK (cooldown_hours BETWEEN 1 AND 168);

COMMIT;

-- Record pre-trade live order-book spread and expected impact on trade_bot_trades (decision 47 step 4).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS entry_spread_bps NUMERIC,
    ADD COLUMN IF NOT EXISTS entry_impact_bps NUMERIC;

COMMIT;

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

-- Binance 1m order book snapshot with visible band depth (decision 52 step S4).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn_book_1m (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    event_time TIMESTAMPTZ NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    mid NUMERIC NOT NULL CHECK (
        mid > 0 AND mid NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    bid_qty_px_5bps NUMERIC CHECK (
        bid_qty_px_5bps IS NULL
        OR (
            bid_qty_px_5bps >= 0
            AND bid_qty_px_5bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_qty_px_10bps NUMERIC CHECK (
        bid_qty_px_10bps IS NULL
        OR (
            bid_qty_px_10bps >= 0
            AND bid_qty_px_10bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_qty_px_25bps NUMERIC CHECK (
        bid_qty_px_25bps IS NULL
        OR (
            bid_qty_px_25bps >= 0
            AND bid_qty_px_25bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_5bps NUMERIC CHECK (
        ask_qty_px_5bps IS NULL
        OR (
            ask_qty_px_5bps >= 0
            AND ask_qty_px_5bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_10bps NUMERIC CHECK (
        ask_qty_px_10bps IS NULL
        OR (
            ask_qty_px_10bps >= 0
            AND ask_qty_px_10bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_25bps NUMERIC CHECK (
        ask_qty_px_25bps IS NULL
        OR (
            ask_qty_px_25bps >= 0
            AND ask_qty_px_25bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_covered_bps NUMERIC CHECK (
        bid_covered_bps IS NULL
        OR (
            bid_covered_bps >= 0
            AND bid_covered_bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_covered_bps NUMERIC CHECK (
        ask_covered_bps IS NULL
        OR (
            ask_covered_bps >= 0
            AND ask_covered_bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_exhausted BOOLEAN NOT NULL,
    ask_exhausted BOOLEAN NOT NULL,
    depth_source TEXT NOT NULL CHECK (length(depth_source) > 0),
    requested_levels INTEGER NOT NULL CHECK (requested_levels > 0),
    bids JSONB NOT NULL,
    asks JSONB NOT NULL,
    PRIMARY KEY (time, symbol),
    CHECK (event_time - time < INTERVAL '1 minute')
);

SELECT public.create_hypertable(
    'bn_book_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_book_1m_symbol_time
    ON bn_book_1m (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_book_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

COMMIT;

-- Mirror migrate_bn_features.sql (decision 52 step S5). Skip when M2 is not installed yet.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE INDEX IF NOT EXISTS idx_bn_kline_1m_rest_receipt
    ON public.bn_kline_1m (receipt_timestamp)
    WHERE source = 'rest';
DO $bn_features$
BEGIN
    IF to_regclass('public.market_features_1m') IS NOT NULL
       AND to_regclass('public.feature_hourly') IS NOT NULL THEN
        CREATE SCHEMA IF NOT EXISTS bn;
        CREATE TABLE IF NOT EXISTS bn.market_features_1m (
            LIKE public.market_features_1m
            INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
        ALTER TABLE bn.market_features_1m
            ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'live',
            ADD COLUMN IF NOT EXISTS funding_interval_hours INTEGER;
        PERFORM public.create_hypertable(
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
        PERFORM public.add_compression_policy(
            'bn.market_features_1m',
            INTERVAL '7 days',
            if_not_exists => TRUE
        );
        PERFORM public.add_retention_policy(
            'bn.market_features_1m',
            INTERVAL '180 days',
            if_not_exists => TRUE
        );
        CREATE TABLE IF NOT EXISTS bn.feature_hourly (
            LIKE public.feature_hourly
            INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
        -- Mirror migrate_bn_history.sql (decision 52 step S6).
        ALTER TABLE bn.feature_hourly
            ALTER COLUMN long_liq_usd DROP NOT NULL,
            ALTER COLUMN short_liq_usd DROP NOT NULL;
        CREATE TABLE IF NOT EXISTS bn.history_progress (
            symbol TEXT NOT NULL,
            day DATE NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending'
                CHECK (state IN ('pending', 'done', 'error')),
            rows INTEGER DEFAULT 0 CHECK (rows IS NULL OR rows >= 0),
            source_files JSONB DEFAULT '{}'::jsonb,
            error TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (symbol, day)
        );
        CREATE INDEX IF NOT EXISTS idx_bn_history_progress_day_state
            ON bn.history_progress (day DESC, state);
    END IF;
END
$bn_features$;
COMMIT;

-- Mirror migrate_bn_switch.sql (Step S8). Runs only when bn.market_features_1m
-- and all public derived tables are already present.
DO $bn_switch$
DECLARE
    tbl TEXT;
    seq TEXT;
    fk RECORD;
BEGIN
    IF to_regclass('bn.market_features_1m') IS NULL
       OR to_regclass('public.library_cases') IS NULL
       OR to_regclass('public.library_cycle_matches') IS NULL
       OR to_regclass('public.library_cycle_analyses') IS NULL THEN
        RETURN;
    END IF;

    PERFORM set_config('lock_timeout', '2s', true);

    CREATE OR REPLACE VIEW bn.candles AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        '1m'::text AS interval,
        open,
        high,
        low,
        close,
        volume
    FROM public.bn_kline_1m;

    CREATE OR REPLACE VIEW bn.candles_5m AS
    SELECT
        public.time_bucket(INTERVAL '5 minutes', time) AS time,
        'BINANCE'::text AS exchange,
        symbol,
        public.first(open, time) AS open,
        max(high) AS high,
        min(low) AS low,
        public.last(close, time) AS close,
        sum(volume) AS volume
    FROM public.bn_kline_1m
    GROUP BY public.time_bucket(INTERVAL '5 minutes', time), symbol;

    CREATE OR REPLACE VIEW bn.candles_1h AS
    SELECT
        public.time_bucket(INTERVAL '1 hour', time) AS time,
        'BINANCE'::text AS exchange,
        symbol,
        public.first(open, time) AS open,
        max(high) AS high,
        min(low) AS low,
        public.last(close, time) AS close,
        sum(volume) AS volume
    FROM public.bn_kline_1m
    GROUP BY public.time_bucket(INTERVAL '1 hour', time), symbol;

    CREATE OR REPLACE VIEW bn.candles_1d AS
    SELECT
        public.time_bucket(INTERVAL '1 day', time) AS time,
        'BINANCE'::text AS exchange,
        symbol,
        public.first(open, time) AS open,
        max(high) AS high,
        min(low) AS low,
        public.last(close, time) AS close,
        sum(volume) AS volume
    FROM public.bn_kline_1m
    GROUP BY public.time_bucket(INTERVAL '1 day', time), symbol;

    CREATE OR REPLACE VIEW bn.open_interest AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        open_interest
    FROM public.bn_open_interest;

    CREATE OR REPLACE VIEW bn.funding_rates AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        funding_rate_est AS funding_rate,
        next_funding_time
    FROM public.bn_mark_1m;

    CREATE OR REPLACE VIEW bn.liquidations AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        concat_ws(
            ':',
            (extract(epoch FROM time) * 1000)::bigint,
            symbol,
            side,
            quantity,
            price
        ) AS liquidation_id,
        side,
        quantity,
        price
    FROM public.bn_liquidations;

    CREATE OR REPLACE VIEW bn.long_short_ratios AS
    SELECT
        time,
        symbol,
        CASE metric
            WHEN 'global_account' THEN 'all_accounts'::text
            WHEN 'top_position' THEN 'top_positions'::text
            ELSE metric
        END AS metric,
        '5m'::text AS period,
        ratio,
        receipt_timestamp
    FROM public.bn_ratios_5m;

    CREATE OR REPLACE VIEW bn.orderbook_snapshots AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        event_time AS book_timestamp,
        bids,
        asks,
        mid,
        bid_qty_px_5bps,
        bid_qty_px_10bps,
        bid_qty_px_25bps,
        ask_qty_px_5bps,
        ask_qty_px_10bps,
        ask_qty_px_25bps,
        bid_covered_bps,
        ask_covered_bps,
        bid_exhausted,
        ask_exhausted,
        depth_source
    FROM public.bn_book_1m;

    CREATE OR REPLACE VIEW bn.mark_index_prices AS
    SELECT
        time,
        'BINANCE'::text AS exchange,
        symbol,
        receipt_timestamp,
        mark_price,
        index_price,
        event_time AS mark_timestamp,
        CASE
            WHEN index_price IS NOT NULL THEN event_time
            ELSE NULL::timestamptz
        END AS index_timestamp
    FROM public.bn_mark_1m;

    CREATE OR REPLACE VIEW bn.mark_index_candles AS
    SELECT
        time,
        symbol,
        'mark'::text AS source,
        mark_price AS open,
        mark_price AS high,
        mark_price AS low,
        mark_price AS close,
        receipt_timestamp
    FROM public.bn_mark_1m
    UNION ALL
    SELECT
        time,
        symbol,
        'index'::text AS source,
        index_price AS open,
        index_price AS high,
        index_price AS low,
        index_price AS close,
        receipt_timestamp
    FROM public.bn_mark_1m
    WHERE index_price IS NOT NULL;

    CREATE OR REPLACE VIEW bn.trades AS
    SELECT
        NULL::timestamptz AS time,
        NULL::text AS exchange,
        NULL::text AS symbol,
        NULL::timestamptz AS receipt_timestamp,
        NULL::text AS trade_id,
        NULL::integer AS trade_count,
        NULL::numeric AS price,
        NULL::numeric AS quantity,
        NULL::text AS side
    WHERE FALSE;

    FOREACH tbl IN ARRAY ARRAY[
        'library_cases', 'library_case_digests', 'library_case_analyses',
        'library_cycles', 'library_cycle_legacy_cases',
        'library_cycle_matches', 'library_cycle_analyses',
        'cycle_watch_squeeze', 'cycle_watch_rocket', 'cycle_type_events',
        'case_anchors', 'case_signals',
        'quality_logs', 'feed_episodes',
        'feature_invalidations', 'feature_invalidations_recent',
        'basis_feature_invalidations', 'liquidation_feature_invalidations',
        'feature_cvd_invalidations', 'cvd_rollup_ready',
        'cvd_backfill_days', 'cvd_backfill_progress',
        'mark_index_candle_revisions', 'trade_repaired_minutes', 'trade_notional_1m'
    ] LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS bn.%I ('
            'LIKE public.%I '
            'INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY '
            'INCLUDING CONSTRAINTS INCLUDING INDEXES)',
            tbl, tbl
        );
    END LOOP;

    CREATE TABLE IF NOT EXISTS bn.library_case_minutes (
        LIKE bn.market_features_1m,
        case_id UUID NOT NULL REFERENCES bn.library_cases(id) ON DELETE CASCADE,
        PRIMARY KEY (case_id, symbol, time)
    );
    CREATE TABLE IF NOT EXISTS bn.library_cycle_minutes (
        LIKE bn.market_features_1m,
        cycle_id BIGINT NOT NULL REFERENCES bn.library_cycles(id) ON DELETE CASCADE,
        PRIMARY KEY (cycle_id, symbol, time),
        CHECK (symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
    );
    CREATE TABLE IF NOT EXISTS bn.library_reference_minutes (
        LIKE bn.market_features_1m,
        PRIMARY KEY (symbol, time),
        CHECK (symbol IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
    );

    PERFORM public.create_hypertable(
        'bn.quality_logs', 'time',
        chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE
    );
    PERFORM public.add_retention_policy(
        'bn.quality_logs', INTERVAL '7 days', if_not_exists => TRUE
    );
    PERFORM public.create_hypertable(
        'bn.feed_episodes', 'started_at',
        chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE
    );
    PERFORM public.add_retention_policy(
        'bn.feed_episodes', INTERVAL '180 days', if_not_exists => TRUE
    );
    PERFORM public.create_hypertable(
        'bn.mark_index_candle_revisions', 'time',
        chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE
    );
    PERFORM public.add_retention_policy(
        'bn.mark_index_candle_revisions', INTERVAL '7 days', if_not_exists => TRUE
    );
    PERFORM public.create_hypertable(
        'bn.trade_repaired_minutes', 'time',
        chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE
    );
    PERFORM public.add_retention_policy(
        'bn.trade_repaired_minutes', INTERVAL '7 days', if_not_exists => TRUE
    );
    PERFORM public.create_hypertable(
        'bn.trade_notional_1m', 'time',
        chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE,
        create_default_indexes => FALSE
    );
    PERFORM public.add_retention_policy(
        'bn.trade_notional_1m', INTERVAL '7 days', if_not_exists => TRUE
    );

    FOREACH tbl IN ARRAY ARRAY[
        'cycle_type_events', 'case_anchors', 'case_signals'
    ] LOOP
        seq := tbl || '_id_seq';
        EXECUTE format('CREATE SEQUENCE IF NOT EXISTS bn.%I AS bigint', seq);
        EXECUTE format('ALTER SEQUENCE bn.%I OWNED BY bn.%I.id', seq, tbl);
        EXECUTE format(
            'ALTER TABLE bn.%I ALTER COLUMN id SET DEFAULT nextval(%L::regclass)',
            tbl,
            'bn.' || seq
        );
    END LOOP;

    FOR fk IN
        SELECT * FROM (VALUES
            ('library_case_digests', 'library_case_digests_case_id_fkey',
                'FOREIGN KEY (case_id) REFERENCES bn.library_cases(id) ON DELETE CASCADE'),
            ('library_case_analyses', 'library_case_analyses_case_id_fkey',
                'FOREIGN KEY (case_id) REFERENCES bn.library_cases(id) ON DELETE CASCADE'),
            ('library_cycles', 'library_cycles_linked_cycle_id_fkey',
                'FOREIGN KEY (linked_cycle_id) REFERENCES bn.library_cycles(id) ON DELETE SET NULL'),
            ('library_cycle_legacy_cases', 'library_cycle_legacy_cases_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('library_cycle_matches', 'library_cycle_matches_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('library_cycle_analyses', 'library_cycle_analyses_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('cvd_backfill_progress', 'cvd_backfill_progress_day_fkey',
                'FOREIGN KEY (day) REFERENCES bn.cvd_backfill_days(day) ON DELETE CASCADE')
        ) AS t(tbl, conname, def)
    LOOP
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conrelid = format('bn.%I', fk.tbl)::regclass
              AND conname = fk.conname
        ) THEN
            EXECUTE format(
                'ALTER TABLE bn.%I ADD CONSTRAINT %I %s',
                fk.tbl, fk.conname, fk.def
            );
        END IF;
    END LOOP;

    EXECUTE $ddl$
CREATE MATERIALIZED VIEW IF NOT EXISTS bn.market_features_status_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT public.time_bucket(INTERVAL '1 hour', time) AS bucket, symbol,
    count(*) AS present_minutes,
    bool_and(is_final IS TRUE) AS all_final,
    count(*) FILTER (WHERE trade_status = 'ZERO' OR (trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)) AS trade_valid_minutes,
    sum(delta_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS delta_usd,
    sum(volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS volume_usd,
    sum(buy_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS buy_volume_usd,
    sum(sell_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS sell_volume_usd,
    count(*) FILTER (WHERE liq_status = 'NONE_OBSERVED' OR (liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)) AS liq_valid_minutes,
    sum(long_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS long_liq_usd,
    sum(short_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS short_liq_usd
FROM bn.market_features_1m
GROUP BY public.time_bucket(INTERVAL '1 hour', time), symbol
WITH NO DATA;
$ddl$;
    PERFORM public.add_continuous_aggregate_policy('bn.market_features_status_1h',
        start_offset => INTERVAL '4 days', end_offset => INTERVAL '1 hour',
        schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
END
$bn_switch$;

-- Mirror scripts/migrate_live_picks.sql (live library-match picks in schema bn).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.live_pick_scans (
    bar_time TIMESTAMPTZ PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    library_version TEXT,
    code_commit TEXT,
    coins_scanned INTEGER NOT NULL DEFAULT 0 CHECK (coins_scanned >= 0),
    skipped JSONB NOT NULL DEFAULT '[]'::jsonb,
    qualified INTEGER NOT NULL DEFAULT 0 CHECK (qualified >= 0),
    near_misses JSONB NOT NULL DEFAULT '[]'::jsonb,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    status TEXT NOT NULL CHECK (status IN ('ok', 'late', 'failed', 'not_scanned')),
    error TEXT
);

CREATE TABLE IF NOT EXISTS bn.live_picks (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    decision_bar TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    entry_bar TIMESTAMPTZ,
    entry_price DOUBLE PRECISION CHECK (entry_price IS NULL OR entry_price > 0),
    library_version TEXT,
    code_commit TEXT,
    median_distance DOUBLE PRECISION,
    threshold DOUBLE PRECISION,
    closeness DOUBLE PRECISION,
    has_spot BOOLEAN NOT NULL DEFAULT FALSE,
    missing JSONB NOT NULL DEFAULT '[]'::jsonb,
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    path JSONB,
    state TEXT NOT NULL CHECK (state IN ('pending', 'holding', 'left')),
    counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_checked_bar TIMESTAMPTZ,
    last_price DOUBLE PRECISION CHECK (last_price IS NULL OR last_price > 0),
    pending_missed_bars SMALLINT NOT NULL DEFAULT 0 CHECK (pending_missed_bars >= 0),
    exit_signal_bar TIMESTAMPTZ,
    exit_bar TIMESTAMPTZ,
    exit_price DOUBLE PRECISION CHECK (exit_price IS NULL OR exit_price > 0),
    exit_reason TEXT CHECK (
        exit_reason IS NULL
        OR exit_reason IN (
            'wrong_buy', 'sell_top_fall', 'split', 'extended', 'entry_missing'
        )
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, decision_bar)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bn_live_picks_one_active_per_symbol
    ON bn.live_picks (symbol) WHERE state <> 'left';

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_decision_bar
    ON bn.live_picks (decision_bar DESC, closeness ASC NULLS LAST, id ASC);

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_state_updated
    ON bn.live_picks (state, exit_bar DESC NULLS LAST, updated_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS bn.live_pick_checks (
    pick_id BIGINT NOT NULL REFERENCES bn.live_picks(id) ON DELETE CASCADE,
    bar_time TIMESTAMPTZ NOT NULL,
    counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    action TEXT NOT NULL,
    price DOUBLE PRECISION CHECK (price IS NULL OR price > 0),
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (pick_id, bar_time)
);

CREATE TABLE IF NOT EXISTS bn.live_pick_symbol_state (
    symbol TEXT PRIMARY KEY,
    last_exit_bar TIMESTAMPTZ,
    seen_not_buy_since_exit BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;

-- Mirror scripts/migrate_short_v8.sql (V8 failed-rebound short trades & scans in schema bn).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.v8_scans (
    bar_time TIMESTAMPTZ PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    rule_version INTEGER NOT NULL DEFAULT 8,
    code_commit TEXT,
    status TEXT NOT NULL CHECK (status IN ('ok', 'late', 'failed', 'not_scanned')),
    coins INTEGER NOT NULL DEFAULT 0 CHECK (coins >= 0),
    prefiltered INTEGER NOT NULL DEFAULT 0 CHECK (prefiltered >= 0),
    entries INTEGER NOT NULL DEFAULT 0 CHECK (entries >= 0),
    reason_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    near_misses JSONB NOT NULL DEFAULT '[]'::jsonb,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    error TEXT
);

CREATE TABLE IF NOT EXISTS bn.v8_trades (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    rule_version INTEGER NOT NULL DEFAULT 8,
    code_commit TEXT,
    state TEXT NOT NULL CHECK (
        state IN ('pending_entry', 'open', 'pending_exit', 'closed', 'cancelled')
    ),
    decision_bar TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    decision_close DOUBLE PRECISION CHECK (
        decision_close IS NULL OR decision_close > 0
    ),
    entry_bar TIMESTAMPTZ,
    entry_price DOUBLE PRECISION CHECK (entry_price IS NULL OR entry_price > 0),
    cancel_reason TEXT,
    high_48h DOUBLE PRECISION NOT NULL CHECK (high_48h > 0),
    high_48h_bar TIMESTAMPTZ NOT NULL,
    low_72h DOUBLE PRECISION NOT NULL CHECK (low_72h > 0),
    low_72h_bar TIMESTAMPTZ NOT NULL,
    pump_ratio DOUBLE PRECISION NOT NULL CHECK (pump_ratio > 0),
    weak_k_bar TIMESTAMPTZ NOT NULL,
    rebound_high DOUBLE PRECISION NOT NULL CHECK (rebound_high > 0),
    rebound_gap_pct DOUBLE PRECISION,
    shadow_rebound_high DOUBLE PRECISION NOT NULL CHECK (shadow_rebound_high > 0),
    entry_features JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_checked_bar TIMESTAMPTZ,
    last_price DOUBLE PRECISION CHECK (last_price IS NULL OR last_price > 0),
    max_close_held DOUBLE PRECISION CHECK (
        max_close_held IS NULL OR max_close_held > 0
    ),
    min_close_held DOUBLE PRECISION CHECK (
        min_close_held IS NULL OR min_close_held > 0
    ),
    last_unknown_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    exit_signal_bar TIMESTAMPTZ,
    exit_reason TEXT CHECK (
        exit_reason IS NULL OR exit_reason IN ('take_profit', 'rebound_broken')
    ),
    exit_late BOOLEAN NOT NULL DEFAULT FALSE,
    exit_bar TIMESTAMPTZ,
    exit_price DOUBLE PRECISION CHECK (exit_price IS NULL OR exit_price > 0),
    exit_delay_bars INTEGER NOT NULL DEFAULT 0 CHECK (exit_delay_bars >= 0),
    hold_minutes INTEGER CHECK (hold_minutes IS NULL OR hold_minutes >= 0),
    gross_return_pct DOUBLE PRECISION,
    fee_pct DOUBLE PRECISION NOT NULL DEFAULT 0.20,
    funding_pct DOUBLE PRECISION,
    funding_resolved BOOLEAN NOT NULL DEFAULT FALSE,
    funding_settlements JSONB NOT NULL DEFAULT '[]'::jsonb,
    net_return_pct DOUBLE PRECISION,
    market_median_ratio DOUBLE PRECISION CHECK (
        market_median_ratio IS NULL OR market_median_ratio > 0
    ),
    market_coin_count INTEGER CHECK (
        market_coin_count IS NULL OR market_coin_count >= 0
    ),
    market_short_return_pct DOUBLE PRECISION,
    excess_return_pct DOUBLE PRECISION,
    pump_reset_seen BOOLEAN NOT NULL DEFAULT FALSE,
    pump_reset_bar TIMESTAMPTZ,
    shadow_state TEXT NOT NULL DEFAULT 'pending' CHECK (
        shadow_state IN (
            'pending', 'open', 'pending_exit', 'closed', 'cancelled'
        )
    ),
    shadow_last_checked_bar TIMESTAMPTZ,
    shadow_exit_signal_bar TIMESTAMPTZ,
    shadow_exit_reason TEXT CHECK (
        shadow_exit_reason IS NULL
        OR shadow_exit_reason IN ('take_profit', 'rebound_broken')
    ),
    shadow_exit_bar TIMESTAMPTZ,
    shadow_exit_price DOUBLE PRECISION CHECK (
        shadow_exit_price IS NULL OR shadow_exit_price > 0
    ),
    shadow_gross_return_pct DOUBLE PRECISION,
    shadow_net_return_pct DOUBLE PRECISION,
    entry_cycle_id BIGINT,
    entry_cycle_status TEXT,
    entry_cycle_phase TEXT,
    cycle_id BIGINT,
    cycle_status TEXT,
    cycle_phase TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, decision_bar)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bn_v8_trades_one_active_per_symbol
    ON bn.v8_trades (symbol)
    WHERE state IN ('pending_entry', 'open', 'pending_exit');

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_state_exit
    ON bn.v8_trades (state, exit_bar DESC NULLS LAST, decision_bar DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_scorecard
    ON bn.v8_trades (rule_version, exit_bar ASC, symbol ASC)
    WHERE state = 'closed';

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_shadow_active
    ON bn.v8_trades (shadow_state)
    WHERE shadow_state IN ('open', 'pending_exit');

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_symbol_closed
    ON bn.v8_trades (symbol, exit_bar DESC, id DESC)
    WHERE state = 'closed';

COMMIT;

-- Preserve Binance signal symbol and OKX price multiplier on trade_bot_trades,
-- and enforce one active (pending/open) live trade per OKX symbol.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS binance_symbol TEXT,
    ADD COLUMN IF NOT EXISTS okx_price_mult INTEGER
        CHECK (okx_price_mult IS NULL OR okx_price_mult > 0);

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_binance_symbol
    ON trade_bot_trades (exchange, env, binance_symbol, created_at DESC)
    WHERE binance_symbol IS NOT NULL;

DO $$
DECLARE
    dup_count INTEGER;
    dup_sample TEXT;
BEGIN
    SELECT count(*), string_agg(exchange || '/' || env || '/' || symbol, ', ')
    INTO dup_count, dup_sample
    FROM (
        SELECT exchange, env, symbol
        FROM trade_bot_trades
        WHERE status IN ('pending', 'open')
        GROUP BY exchange, env, symbol
        HAVING count(*) > 1
        ORDER BY exchange, env, symbol
        LIMIT 5
    ) dups;
    IF dup_count > 0 THEN
        RAISE EXCEPTION
            'Cannot create idx_trade_bot_trades_one_active_okx_symbol: found % active (pending/open) duplicate symbol group(s) in trade_bot_trades (e.g. %). Resolve duplicates before migrating.',
            dup_count, dup_sample;
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_one_active_okx_symbol
    ON trade_bot_trades (exchange, env, symbol)
    WHERE status IN ('pending', 'open');

COMMIT;

-- Per-exchange auto-order switch columns on exchange_order_settings.
-- Default OFF; only the user turns it on via Settings.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE exchange_order_settings
    ADD COLUMN IF NOT EXISTS auto_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS auto_enabled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS auto_disabled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS auto_disabled_reason TEXT;

COMMIT;

-- V8 automated OKX order execution columns, constraints, and breaker counter.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE exchange_order_settings
    ADD COLUMN IF NOT EXISTS auto_consecutive_errors INTEGER NOT NULL DEFAULT 0
        CHECK (auto_consecutive_errors >= 0);

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS v8_trade_id BIGINT,
    ADD COLUMN IF NOT EXISTS ord_id TEXT,
    ADD COLUMN IF NOT EXISTS filled_sz NUMERIC,
    ADD COLUMN IF NOT EXISTS requested_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS used_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS leverage_reason TEXT,
    ADD COLUMN IF NOT EXISTS margin_usdt NUMERIC,
    ADD COLUMN IF NOT EXISTS liq_px NUMERIC,
    ADD COLUMN IF NOT EXISTS stop_algo_id TEXT,
    ADD COLUMN IF NOT EXISTS stop_cl_ord_id TEXT,
    ADD COLUMN IF NOT EXISTS stop_missing_since TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS unknown_first_checked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS pos_mode TEXT,
    ADD COLUMN IF NOT EXISTS close_cl_ord_id TEXT,
    ADD COLUMN IF NOT EXISTS close_unknown_since TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS closed_sz NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS close_attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS stop_cleanup_pending BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_status_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_status_check
    CHECK (status IN ('skipped', 'submitting', 'pending', 'open', 'closed', 'failed'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev', 'rule_top2', 'v8'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN (
        'tp', 'sl', 'time', 'manual', 'liquidation', 'unknown', 'signal',
        'stop_missing', 'liq_inside_stop', 'cancelled'
    ));

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_trade_id
    ON trade_bot_trades (v8_trade_id)
    WHERE v8_trade_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_active_symbol
    ON trade_bot_trades (exchange, env, symbol)
    WHERE source = 'v8' AND status IN ('submitting', 'pending', 'open');

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_recent
    ON trade_bot_trades (exchange, env, source, status, created_at DESC)
    WHERE source = 'v8';

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_stop_cleanup
    ON trade_bot_trades (exchange, env, closed_at ASC)
    WHERE source = 'v8' AND status = 'closed' AND stop_cleanup_pending = TRUE;

COMMIT;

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

-- Mirror migrate_analysis_explanations.sql (plain table, no retention policy).
CREATE TABLE IF NOT EXISTS analysis_explanations (
    id UUID PRIMARY KEY,
    symbol TEXT NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    rules_version TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','running','completed','failed')),
    input JSONB NOT NULL,
    result JSONB,
    error TEXT,
    owner_id UUID,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(symbol, time, fingerprint, prompt_version, provider, model)
);
CREATE INDEX IF NOT EXISTS idx_analysis_explanations_created
    ON analysis_explanations(created_at DESC);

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

-- Mirror scripts/migrate_mover_events.sql. init_db runs before
-- migrate_case_library.sql, so a fresh install cannot create the foreign key
-- here. CI applies the migration after library_cases exists. Re-running
-- init_db later repeats the same DDL.
DO $mover_events$
BEGIN
    IF to_regclass('library_cases') IS NULL THEN
        RETURN;
    END IF;
    PERFORM set_config('lock_timeout', '2s', true);
    CREATE TABLE IF NOT EXISTS mover_engine_state (
        id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
        processed_through TIMESTAMPTZ
    );
    INSERT INTO mover_engine_state (id)
    VALUES (TRUE)
    ON CONFLICT (id) DO NOTHING;
    CREATE TABLE IF NOT EXISTS mover_events (
        id BIGSERIAL PRIMARY KEY,
        symbol TEXT NOT NULL,
        opened_at TIMESTAMPTZ NOT NULL,
        last_trigger_at TIMESTAMPTZ NOT NULL,
        max_change_24h DOUBLE PRECISION NOT NULL,
        low_at TIMESTAMPTZ NOT NULL,
        low_price DOUBLE PRECISION NOT NULL,
        peak_at TIMESTAMPTZ NOT NULL,
        peak_price DOUBLE PRECISION NOT NULL,
        trough_at TIMESTAMPTZ,
        trough_price DOUBLE PRECISION,
        back_at TIMESTAMPTZ,
        last_at TIMESTAMPTZ NOT NULL,
        last_price DOUBLE PRECISION NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('rising', 'falling', 'back', 'ended')),
        ended_at TIMESTAMPTZ,
        spark JSONB NOT NULL DEFAULT '[]'::jsonb,
        case_id UUID REFERENCES library_cases(id) ON DELETE SET NULL,
        rule_version TEXT NOT NULL DEFAULT 'chg24>=0.20/merge72h/track7d',
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (symbol, opened_at)
    );
    CREATE UNIQUE INDEX IF NOT EXISTS idx_mover_events_one_open
        ON mover_events (symbol)
        WHERE ended_at IS NULL;
    CREATE INDEX IF NOT EXISTS idx_mover_events_opened
        ON mover_events (opened_at DESC, id DESC);
END
$mover_events$;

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

-- Versioned opportunity models and the prediction log. feature_hourly stays
-- the source of inputs. The legacy opportunities table is untouched.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS opportunity_models (
    version TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('move', 'up')),
    label TEXT NOT NULL,
    features JSONB NOT NULL,
    weights JSONB NOT NULL,
    intercept DOUBLE PRECISION NOT NULL,
    mean JSONB NOT NULL,
    sd JSONB NOT NULL,
    trained_from TIMESTAMPTZ NOT NULL,
    trained_until TIMESTAMPTZ NOT NULL,
    calibration JSONB NOT NULL,
    metrics JSONB NOT NULL,
    active BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_opportunity_models_one_active
    ON opportunity_models (kind)
    WHERE active;
CREATE TABLE IF NOT EXISTS opportunity_predictions (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    model_version TEXT NOT NULL REFERENCES opportunity_models (version),
    kind TEXT NOT NULL CHECK (kind IN ('move', 'up')),
    score DOUBLE PRECISION,
    rank INTEGER,
    eligible BOOLEAN NOT NULL,
    already_moving BOOLEAN NOT NULL,
    contributions JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    max_up DOUBLE PRECISION,
    max_down DOUBLE PRECISION,
    up20 BOOLEAN,
    down20 BOOLEAN,
    up_first BOOLEAN,
    outcome_at TIMESTAMPTZ,
    PRIMARY KEY (hour, symbol, model_version)
);
CREATE INDEX IF NOT EXISTS idx_opportunity_predictions_pending
    ON opportunity_predictions (hour)
    WHERE outcome_at IS NULL;
COMMIT;

-- Consensus extraction runs and the conditions they produced.
-- A completed run becomes current; older runs stay for history.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS consensus_runs (
    id UUID PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    error_kind TEXT,
    error TEXT,
    provider TEXT,
    model TEXT,
    prompt_version TEXT,
    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'daily')),
    case_ids UUID[] NOT NULL DEFAULT '{}',
    skipped_cases JSONB NOT NULL DEFAULT '{}',
    input JSONB,
    result JSONB,
    duration_ms INTEGER,
    is_current BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_consensus_runs_one_current
    ON consensus_runs (is_current)
    WHERE is_current;

CREATE INDEX IF NOT EXISTS idx_consensus_runs_active
    ON consensus_runs (status)
    WHERE status IN ('pending', 'running');

CREATE TABLE IF NOT EXISTS consensus_conditions (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 12),
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    clauses JSONB NOT NULL,
    rationale TEXT NOT NULL CHECK (char_length(rationale) BETWEEN 1 AND 120),
    support_count INTEGER NOT NULL DEFAULT 0 CHECK (support_count >= 0),
    support_total INTEGER NOT NULL DEFAULT 0 CHECK (support_total >= 0),
    support_case_ids UUID[] NOT NULL DEFAULT '{}',
    stats JSONB,
    verdict TEXT,
    unstable BOOLEAN NOT NULL DEFAULT FALSE,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    enabled_by_user BOOLEAN NOT NULL DEFAULT FALSE,
    stats_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, ordinal)
);

COMMIT;

-- Hourly scan of the current consensus conditions and what each hit did next.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS consensus_scans (
    hour TIMESTAMPTZ NOT NULL,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    scanned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    conditions INTEGER NOT NULL,
    hits INTEGER NOT NULL,
    backfill BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (run_id, hour)
);

CREATE INDEX IF NOT EXISTS idx_consensus_scans_hour
    ON consensus_scans (hour);

CREATE TABLE IF NOT EXISTS consensus_signals (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    condition_id UUID NOT NULL REFERENCES consensus_conditions (id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES consensus_runs (id) ON DELETE CASCADE,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    enabled BOOLEAN NOT NULL,
    actual JSONB NOT NULL,
    episode_start BOOLEAN NOT NULL,
    streak_hours INTEGER NOT NULL CHECK (streak_hours >= 1),
    backfill BOOLEAN NOT NULL DEFAULT FALSE,
    max_up DOUBLE PRECISION,
    max_down DOUBLE PRECISION,
    up20 BOOLEAN,
    down20 BOOLEAN,
    outcome_at TIMESTAMPTZ,
    PRIMARY KEY (condition_id, symbol, hour)
);

CREATE INDEX IF NOT EXISTS idx_consensus_signals_hour
    ON consensus_signals (hour);

CREATE INDEX IF NOT EXISTS idx_consensus_signals_pending
    ON consensus_signals (hour)
    WHERE outcome_at IS NULL;

COMMIT;

-- Standard bracket outcomes for consensus episodes.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE consensus_signals
    ADD COLUMN IF NOT EXISTS trade_kind TEXT CHECK (trade_kind IN ('tp', 'sl', 'time')),
    ADD COLUMN IF NOT EXISTS trade_ret DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS trade_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_consensus_signals_trade_pending
    ON consensus_signals (hour)
    WHERE trade_at IS NULL AND episode_start;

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

CREATE TABLE IF NOT EXISTS top_warning_days (
    bar_open TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    close DOUBLE PRECISION NOT NULL,
    low30 DOUBLE PRECISION NOT NULL,
    ls DOUBLE PRECISION,
    ls_min DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    tp_max DOUBLE PRECISION,
    status TEXT NOT NULL CHECK (status IN ('ready', 'insufficient')),
    red BOOLEAN NOT NULL,
    first BOOLEAN NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (bar_open, symbol)
);

CREATE TABLE IF NOT EXISTS top_warning_runs (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    bar_open TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running', 'ok', 'partial', 'failed')),
    symbols INTEGER NOT NULL DEFAULT 0,
    pump_count INTEGER NOT NULL DEFAULT 0,
    red_count INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    backfill BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_top_warning_runs_bar ON top_warning_runs (bar_open DESC, id DESC);
COMMIT;

-- Mirror scripts/migrate_phase.sql.
CREATE TABLE IF NOT EXISTS phase_days (
    bar_open TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ready', 'insufficient')),
    phase TEXT CHECK (phase IN ('quiet','range','launch','rally','pullback','decline')),
    close DOUBLE PRECISION,
    base DOUBLE PRECISION,
    price_x DOUBLE PRECISION,
    launch_bar TIMESTAMPTZ,
    day_in_cycle INTEGER,
    peak_bar TIMESTAMPTZ,
    peak_close DOUBLE PRECISION,
    days_since_peak INTEGER,
    drawdown DOUBLE PRECISION,
    doubled BOOLEAN,
    vol_x DOUBLE PRECISION,
    range30 DOUBLE PRECISION,
    vshrink DOUBLE PRECISION,
    oi30 DOUBLE PRECISION,
    oi_usd DOUBLE PRECISION,
    oi_vs_launch DOUBLE PRECISION,
    oi_vs_peak DOUBLE PRECISION,
    ls DOUBLE PRECISION,
    ls_pre DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    tp_pre DOUBLE PRECISION,
    fund_1d DOUBLE PRECISION,
    fund_14d DOUBLE PRECISION,
    fetched_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (bar_open, symbol),
    base_next DOUBLE PRECISION,
    above BOOLEAN,
    CHECK ((status = 'ready') = (phase IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS phase_runs (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    bar_open TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running','ok','partial','failed')),
    symbols INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_phase_days_symbol_bar ON phase_days (symbol, bar_open DESC);
CREATE INDEX IF NOT EXISTS idx_phase_runs_bar ON phase_runs (bar_open DESC, id DESC);

CREATE TABLE IF NOT EXISTS phase_cycles (
    symbol TEXT NOT NULL,
    launch_bar TIMESTAMPTZ NOT NULL,
    base DOUBLE PRECISION NOT NULL,
    peak_bar TIMESTAMPTZ NOT NULL,
    peak_close DOUBLE PRECISION NOT NULL,
    peak_x DOUBLE PRECISION NOT NULL,
    days_to_peak INTEGER NOT NULL,
    first_pullback_bar TIMESTAMPTZ,
    first_decline_bar TIMESTAMPTZ,
    max_drawdown DOUBLE PRECISION NOT NULL,
    end_bar TIMESTAMPTZ,
    end_reason TEXT,
    status TEXT NOT NULL,
    doubled BOOLEAN NOT NULL,
    days INTEGER NOT NULL,
    l_vol_x DOUBLE PRECISION,
    l_oi_vs_launch DOUBLE PRECISION,
    l_ls DOUBLE PRECISION,
    l_ls_pre DOUBLE PRECISION,
    l_tp DOUBLE PRECISION,
    l_tp_pre DOUBLE PRECISION,
    l_fund_1d DOUBLE PRECISION,
    p_price_x DOUBLE PRECISION,
    p_oi_vs_launch DOUBLE PRECISION,
    p_vol_x DOUBLE PRECISION,
    p_ls DOUBLE PRECISION,
    p_tp DOUBLE PRECISION,
    p_fund_1d DOUBLE PRECISION,
    d_drawdown DOUBLE PRECISION,
    d_oi_vs_peak DOUBLE PRECISION,
    d_ls DOUBLE PRECISION,
    d_tp DOUBLE PRECISION,
    PRIMARY KEY (symbol, launch_bar),
    CHECK (status IN ('open','closed')),
    CHECK (end_reason IN ('base','time')),
    CHECK ((status = 'closed') = (end_bar IS NOT NULL)),
    CHECK ((end_bar IS NULL) = (end_reason IS NULL))
);
CREATE INDEX IF NOT EXISTS idx_phase_cycles_launch ON phase_cycles (launch_bar DESC, symbol);
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE feature_hourly ADD COLUMN IF NOT EXISTS top_position_ls_last DOUBLE PRECISION;

CREATE TABLE IF NOT EXISTS top_warning_live (
    symbol TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit')),
    price DOUBLE PRECISION,
    ls DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    low30 DOUBLE PRECISION,
    ls_min DOUBLE PRECISION,
    tp_max DOUBLE PRECISION,
    minute_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    unlit_since TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS top_warning_events (
    symbol TEXT NOT NULL,
    lit_at TIMESTAMPTZ NOT NULL,
    cleared_at TIMESTAMPTZ,
    price DOUBLE PRECISION NOT NULL,
    ls DOUBLE PRECISION NOT NULL,
    tp DOUBLE PRECISION NOT NULL,
    low30 DOUBLE PRECISION NOT NULL,
    ls_min DOUBLE PRECISION NOT NULL,
    tp_max DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (lit_at, symbol)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_top_warning_events_open
    ON top_warning_events (symbol) WHERE cleared_at IS NULL;

COMMIT;

-- Fresh installs create library_case_minutes from market_features_1m.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE IF EXISTS library_case_minutes
    ADD COLUMN IF NOT EXISTS top_position_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_position_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_position_ls_time TIMESTAMPTZ;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS phase_hours (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ready', 'insufficient')),
    phase TEXT CHECK (phase IN ('range','launch','rally','pullback','decline')),
    close DOUBLE PRECISION,
    base DOUBLE PRECISION,
    price_x DOUBLE PRECISION,
    launch_bar TIMESTAMPTZ,
    day_in_cycle INTEGER,
    peak_bar TIMESTAMPTZ,
    peak_close DOUBLE PRECISION,
    days_since_peak INTEGER,
    drawdown DOUBLE PRECISION,
    doubled BOOLEAN,
    vol_x DOUBLE PRECISION,
    range30 DOUBLE PRECISION,
    vshrink DOUBLE PRECISION,
    oi30 DOUBLE PRECISION,
    oi_usd DOUBLE PRECISION,
    oi_vs_launch DOUBLE PRECISION,
    oi_vs_peak DOUBLE PRECISION,
    ls DOUBLE PRECISION,
    ls_pre DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    tp_pre DOUBLE PRECISION,
    fund_1d DOUBLE PRECISION,
    fund_14d DOUBLE PRECISION,
    base_next DOUBLE PRECISION,
    above BOOLEAN,
    fetched_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (hour, symbol),
    CHECK ((status = 'ready') = (phase IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_phase_hours_symbol_hour
    ON phase_hours (symbol, hour DESC);

-- The nullable hour counts distinguish hourly cycles from former daily cycles.
ALTER TABLE phase_cycles
    ADD COLUMN IF NOT EXISTS hours_to_peak INTEGER,
    ADD COLUMN IF NOT EXISTS hours INTEGER;

CREATE TABLE IF NOT EXISTS phase_hour_run (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    hour TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL
);
COMMIT;
BEGIN;

CREATE TABLE IF NOT EXISTS top_watch_state (
    symbol TEXT PRIMARY KEY,
    episode_start TIMESTAMPTZ NOT NULL,
    climax_at TIMESTAMPTZ NOT NULL,
    climax_sl60 DOUBLE PRECISION NOT NULL,
    high_since_start DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS top_watch_signals (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    symbol TEXT NOT NULL,
    signal_at TIMESTAMPTZ NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    climax_at TIMESTAMPTZ NOT NULL,
    rise DOUBLE PRECISION NOT NULL,
    vol_x DOUBLE PRECISION NOT NULL,
    sl60 DOUBLE PRECISION NOT NULL,
    ll60 DOUBLE PRECISION NOT NULL,
    buy5 DOUBLE PRECISION NOT NULL,
    sell5 DOUBLE PRECISION NOT NULL,
    obi5 DOUBLE PRECISION NOT NULL,
    long5 DOUBLE PRECISION NOT NULL,
    short5 DOUBLE PRECISION NOT NULL,
    high_since_start DOUBLE PRECISION NOT NULL,
    resolved_at TIMESTAMPTZ,
    result TEXT CHECK (result IN ('win', 'lose', 'neither')),
    ret_24h DOUBLE PRECISION,
    max_up DOUBLE PRECISION,
    max_down DOUBLE PRECISION,
    UNIQUE (symbol, signal_at)
);

CREATE INDEX IF NOT EXISTS idx_top_watch_signals_at
    ON top_watch_signals (signal_at DESC);
CREATE INDEX IF NOT EXISTS idx_top_watch_pending
    ON top_watch_signals (signal_at) WHERE resolved_at IS NULL;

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

-- Red light rule v2 (2026-12-15): extend top_warning_live.state with 'past_top'.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE top_warning_live
    DROP CONSTRAINT IF EXISTS top_warning_live_state_check;
ALTER TABLE top_warning_live
    ADD CONSTRAINT top_warning_live_state_check
    CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit', 'past_top'));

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

-- Coin pick agent step 1 (2026-12-16): measured picks & journal only, no orders.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS coin_pick_runs (
    id BIGSERIAL PRIMARY KEY,
    run_at TIMESTAMPTZ NOT NULL,
    rules_version TEXT NOT NULL,
    n_long INTEGER NOT NULL DEFAULT 0,
    n_short INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('ok', 'failed')),
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_coin_pick_runs_run_at
    ON coin_pick_runs (run_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS coin_picks (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES coin_pick_runs(id) ON DELETE CASCADE,
    picked_at TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('long', 'short')),
    rules_version TEXT NOT NULL,
    rank INTEGER NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    rule_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    price_at_pick DOUBLE PRECISION,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    entry_price DOUBLE PRECISION,
    ai_reason TEXT,
    ai_status TEXT NOT NULL DEFAULT 'pending'
        CHECK (ai_status IN ('pending', 'ok', 'failed', 'skipped')),
    ret_1h DOUBLE PRECISION,
    ret_4h DOUBLE PRECISION,
    ret_24h DOUBLE PRECISION,
    alt_ret_24h DOUBLE PRECISION,
    alt_n INTEGER,
    alt_missing INTEGER,
    mfe_24h DOUBLE PRECISION,
    mae_24h DOUBLE PRECISION,
    first_touch TEXT CHECK (first_touch IN ('tp10', 'sl5', 'both', 'none')),
    censored BOOLEAN NOT NULL DEFAULT FALSE,
    filled_at TIMESTAMPTZ,
    UNIQUE (symbol, direction, picked_at)
);

CREATE INDEX IF NOT EXISTS idx_coin_picks_symbol_dir_picked
    ON coin_picks (symbol, direction, picked_at DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_picked_at
    ON coin_picks (picked_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_unfilled
    ON coin_picks (entry_bar_time, id) WHERE filled_at IS NULL;

COMMIT;

-- Pick shadow hypotheses (2026-12-16): key coin_picks by rules_version so r1 and
-- hypothesis tracks can pick the same coin independently without colliding.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_picked_at_key;
ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_rules_version_picked_at_key;
ALTER TABLE coin_picks
    ADD CONSTRAINT coin_picks_symbol_direction_rules_version_picked_at_key
    UNIQUE (symbol, direction, rules_version, picked_at);

CREATE INDEX IF NOT EXISTS idx_coin_picks_track_picked
    ON coin_picks (rules_version, picked_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_sym_dir_track_picked
    ON coin_picks (symbol, direction, rules_version, picked_at DESC);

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

-- 8 live long-entry pick slots, exit-signal log, Jev v2-long chooser, and demo bot (decision 25).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS pick_slot_events (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('long', 'short')),
    slot_index INTEGER NOT NULL CHECK (slot_index BETWEEN 1 AND 8),
    entered_at TIMESTAMPTZ NOT NULL,
    exited_at TIMESTAMPTZ,
    enter_reason TEXT NOT NULL,
    exit_reason TEXT CHECK (exit_reason IN ('rank_drop', 'banned', 'ineligible')),
    rule_tier INTEGER NOT NULL,
    rule_sources JSONB NOT NULL DEFAULT '[]'::jsonb,
    rule_tags JSONB NOT NULL DEFAULT '[]'::jsonb,
    strength DOUBLE PRECISION NOT NULL,
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    price_at_enter DOUBLE PRECISION,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    entry_price DOUBLE PRECISION,
    ret_1h DOUBLE PRECISION,
    ret_4h DOUBLE PRECISION,
    ret_24h DOUBLE PRECISION,
    alt_ret_24h DOUBLE PRECISION,
    alt_n INTEGER,
    alt_missing INTEGER,
    mfe_24h DOUBLE PRECISION,
    mae_24h DOUBLE PRECISION,
    first_touch TEXT CHECK (first_touch IN ('tp10', 'sl5', 'both', 'none')),
    censored BOOLEAN NOT NULL DEFAULT FALSE,
    filled_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_pick_slot_events_active_sym_dir
    ON pick_slot_events (symbol, direction) WHERE exited_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_pick_slot_events_entered
    ON pick_slot_events (entered_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_pick_slot_events_unfilled
    ON pick_slot_events (entry_bar_time, id) WHERE filled_at IS NULL;

CREATE TABLE IF NOT EXISTS jev_exit_observations (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    signal TEXT NOT NULL CHECK (signal IN ('hint_avoid', 'past_top')),
    event_at TIMESTAMPTZ NOT NULL,
    UNIQUE (symbol, signal, event_at)
);

CREATE INDEX IF NOT EXISTS idx_jev_exit_observations_sym_time
    ON jev_exit_observations (symbol, event_at DESC);

CREATE TABLE IF NOT EXISTS jev_decisions (
    id BIGSERIAL PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL,
    trigger_reason TEXT NOT NULL CHECK (trigger_reason IN ('slot_change', 'periodic')),
    schema_version TEXT NOT NULL,
    model_id TEXT,
    chooser_kind TEXT NOT NULL CHECK (chooser_kind IN ('jev', 'null')),
    status TEXT NOT NULL CHECK (status IN ('ok', 'none', 'error', 'circuit_open', 'no_key')),
    error TEXT,
    input_hash TEXT NOT NULL,
    request_json JSONB NOT NULL,
    raw_response_json JSONB,
    latency_ms INTEGER,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    slots_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    random_picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    rule_top2_picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    jev_outcomes JSONB,
    random_outcomes JSONB,
    rule_top2_outcomes JSONB,
    jev_tp10 INTEGER,
    jev_n INTEGER,
    jev_avg_ret_24h DOUBLE PRECISION,
    jev_censored BOOLEAN NOT NULL DEFAULT FALSE,
    jev_bracket_avg_ret DOUBLE PRECISION,
    jev_signal_outcomes JSONB,
    jev_signal_avg_ret DOUBLE PRECISION,
    jev_signal_wins INTEGER,
    jev_signal_exits INTEGER,
    jev_uncapped_avg_ret DOUBLE PRECISION,
    random_tp10 INTEGER,
    random_n INTEGER,
    random_avg_ret_24h DOUBLE PRECISION,
    random_censored BOOLEAN NOT NULL DEFAULT FALSE,
    random_bracket_avg_ret DOUBLE PRECISION,
    random_signal_avg_ret DOUBLE PRECISION,
    rule_top2_tp10 INTEGER,
    rule_top2_n INTEGER,
    rule_top2_avg_ret_24h DOUBLE PRECISION,
    rule_top2_censored BOOLEAN NOT NULL DEFAULT FALSE,
    rule_top2_bracket_avg_ret DOUBLE PRECISION,
    rule_top2_signal_avg_ret DOUBLE PRECISION,
    filled_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jev_decisions_decided
    ON jev_decisions (decided_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_jev_decisions_unfilled
    ON jev_decisions (entry_bar_time, id) WHERE filled_at IS NULL;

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

-- X2 trade-style scoring on pick_slot_events (2026-12-17, decision 29 part b).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE pick_slot_events
    ADD COLUMN IF NOT EXISTS x2_exit_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS x2_exit_reason TEXT,
    ADD COLUMN IF NOT EXISTS x2_exit_signal TEXT,
    ADD COLUMN IF NOT EXISTS x2_gross DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_carry DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_alt_net DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS x2_filled_at TIMESTAMPTZ;

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_x2_exit_reason_check;

ALTER TABLE pick_slot_events
    ADD CONSTRAINT pick_slot_events_x2_exit_reason_check
    CHECK (x2_exit_reason IN (
        'sl', 'top_exit', 'time', 'censored', 'pre_deploy'
    ));

CREATE INDEX IF NOT EXISTS idx_pick_slot_events_x2_unfilled
    ON pick_slot_events (entry_bar_time, id)
    WHERE x2_filled_at IS NULL;

UPDATE pick_slot_events
SET x2_filled_at = now(),
    x2_exit_reason = 'pre_deploy'
WHERE x2_filled_at IS NULL;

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

-- Jev v3 shadow outcomes, rule_top2/jev order_source, and auto trade source constraint (decisions 39 & 40).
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

ALTER TABLE jev_decisions
    ADD COLUMN IF NOT EXISTS v3_outcomes JSONB;

CREATE INDEX IF NOT EXISTS idx_jev_decisions_schema_filled
    ON jev_decisions (schema_version, filled_at DESC)
    WHERE filled_at IS NOT NULL;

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

-- Retire 8-slot pool state machine and switch default auto order_source to Jev (decision 42).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_exit_reason_check;
ALTER TABLE pick_slot_events
    ADD CONSTRAINT pick_slot_events_exit_reason_check
    CHECK (exit_reason IN ('rank_drop', 'banned', 'ineligible', 'pool_retired'));

UPDATE pick_slot_events
SET exited_at = now(),
    exit_reason = 'pool_retired',
    snapshot = coalesce(snapshot, '{}'::jsonb) || '{"exit_detail": "pool_retired"}'::jsonb
WHERE exited_at IS NULL;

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
-- and the M2/library derived tables are already present.
DO $bn_switch$
DECLARE
    tbl TEXT;
    seq TEXT;
    fk RECORD;
BEGIN
    IF to_regclass('bn.market_features_1m') IS NULL
       OR to_regclass('public.library_cases') IS NULL
       OR to_regclass('public.library_cycle_matches') IS NULL
       OR to_regclass('public.library_cycle_analyses') IS NULL
       OR to_regclass('public.feature_vectors') IS NULL THEN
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
        'phase_days', 'phase_runs', 'phase_cycles', 'phase_hours', 'phase_hour_run',
        'top_warning_days', 'top_warning_runs', 'top_warning_live', 'top_warning_events',
        'top_watch_state', 'top_watch_signals',
        'library_cases', 'library_case_digests', 'library_case_analyses',
        'library_cycles', 'library_cycle_legacy_cases',
        'library_cycle_matches', 'library_cycle_analyses',
        'cycle_watch_squeeze', 'cycle_watch_rocket', 'cycle_type_events',
        'case_anchors', 'case_signals',
        'jev_decisions', 'jev_exit_observations', 'pick_slot_events',
        'quality_logs', 'feed_episodes',
        'feature_invalidations', 'feature_invalidations_recent',
        'basis_feature_invalidations', 'liquidation_feature_invalidations',
        'feature_cvd_invalidations', 'cvd_rollup_ready',
        'cvd_backfill_days', 'cvd_backfill_progress',
        'mark_index_candle_revisions', 'trade_repaired_minutes', 'trade_notional_1m',
        'feature_analysis_tasks', 'feature_containers',
        'feature_cases', 'feature_vectors', 'analysis_explanations',
        'coin_pick_runs', 'coin_picks',
        'opportunity_models', 'opportunity_predictions',
        'consensus_runs', 'consensus_conditions', 'consensus_scans', 'consensus_signals',
        'mover_engine_state', 'mover_events'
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
        'cycle_type_events', 'case_anchors', 'case_signals',
        'jev_decisions', 'jev_exit_observations', 'pick_slot_events',
        'coin_pick_runs', 'coin_picks', 'mover_events'
    ] LOOP
        seq := tbl || '_id_seq';
        EXECUTE format('CREATE SEQUENCE IF NOT EXISTS bn.%I AS bigint', seq);
        EXECUTE format('ALTER SEQUENCE bn.%I OWNED BY bn.%I.id', seq, tbl);
        EXECUTE format(
            'ALTER TABLE bn.%I ALTER COLUMN id SET DEFAULT nextval(%L::regclass)',
            tbl, 'bn.' || seq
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
                'FOREIGN KEY (day) REFERENCES bn.cvd_backfill_days(day) ON DELETE CASCADE'),
            ('feature_cases', 'feature_cases_task_id_fkey',
                'FOREIGN KEY (task_id) REFERENCES bn.feature_analysis_tasks(id)'),
            ('feature_cases', 'feature_cases_container_id_fkey',
                'FOREIGN KEY (container_id) REFERENCES bn.feature_containers(id) ON DELETE SET NULL'),
            ('feature_vectors', 'feature_vectors_case_id_fkey',
                'FOREIGN KEY (case_id) REFERENCES bn.feature_cases(id) ON DELETE CASCADE'),
            ('coin_picks', 'coin_picks_run_id_fkey',
                'FOREIGN KEY (run_id) REFERENCES bn.coin_pick_runs(id) ON DELETE CASCADE'),
            ('opportunity_predictions', 'opportunity_predictions_model_version_fkey',
                'FOREIGN KEY (model_version) REFERENCES bn.opportunity_models(version)'),
            ('consensus_conditions', 'consensus_conditions_run_id_fkey',
                'FOREIGN KEY (run_id) REFERENCES bn.consensus_runs(id) ON DELETE CASCADE'),
            ('consensus_scans', 'consensus_scans_run_id_fkey',
                'FOREIGN KEY (run_id) REFERENCES bn.consensus_runs(id) ON DELETE CASCADE'),
            ('consensus_signals', 'consensus_signals_condition_id_fkey',
                'FOREIGN KEY (condition_id) REFERENCES bn.consensus_conditions(id) ON DELETE CASCADE'),
            ('consensus_signals', 'consensus_signals_run_id_fkey',
                'FOREIGN KEY (run_id) REFERENCES bn.consensus_runs(id) ON DELETE CASCADE'),
            ('mover_events', 'mover_events_case_id_fkey',
                'FOREIGN KEY (case_id) REFERENCES bn.library_cases(id) ON DELETE SET NULL')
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

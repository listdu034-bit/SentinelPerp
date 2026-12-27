-- Job-written 5-minute feature table in schema bn (decision 87 step 3).
-- Regular TimescaleDB hypertable (NOT a continuous aggregate):
--   - Key: (symbol, time) where time = 5m bucket START ([time, time + 5m))
--   - Ratios joined at bucket END (ratio.time = time + 5m), no forward-fill
--   - Self-contained rows (no stored cross-row changes like oi_5m_change)
--   - 7-day chunks, columnstore compression after 7 days (segmentby symbol,
--     orderby time DESC), NO retention policy.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.market_features_5m (
    symbol TEXT NOT NULL,
    time TIMESTAMPTZ NOT NULL CHECK (
        time = date_trunc('minute', time, 'UTC')
        AND (extract(minute FROM time AT TIME ZONE 'UTC'))::int % 5 = 0
    ),
    -- OHLCV & trades (from bn.market_features_1m final rows in [time, time + 5m))
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume DOUBLE PRECISION,
    volume_usd DOUBLE PRECISION,
    buy_volume_usd DOUBLE PRECISION,
    sell_volume_usd DOUBLE PRECISION,
    delta_usd DOUBLE PRECISION,
    trade_count BIGINT,
    avg_trade_size_usd DOUBLE PRECISION,
    cvd_last DOUBLE PRECISION,
    cvd_status TEXT,
    trade_status TEXT,
    -- Open interest (last VALID in 5m; no stored oi_5m_change)
    oi DOUBLE PRECISION,
    oi_usd DOUBLE PRECISION,
    oi_status TEXT,
    -- Funding & basis & mark/index
    funding_rate DOUBLE PRECISION,
    funding_interval_hours INTEGER,
    funding_status TEXT,
    basis_mark_index_bps_avg DOUBLE PRECISION,
    basis_mark_index_bps_last DOUBLE PRECISION,
    mark_close DOUBLE PRECISION,
    index_close DOUBLE PRECISION,
    basis_status TEXT,
    -- Native 5m bucket-END ratios (ratio.time = time + 5m; NO forward-fill)
    account_ls_ratio DOUBLE PRECISION,
    account_ls_status TEXT,
    account_ls_time TIMESTAMPTZ,
    account_ls_source TEXT CHECK (
        account_ls_source IS NULL
        OR account_ls_source IN ('live', 'archive')
    ),
    account_ls_known_at TIMESTAMPTZ,
    top_position_ls_ratio DOUBLE PRECISION,
    top_position_ls_status TEXT,
    top_position_ls_time TIMESTAMPTZ,
    top_position_ls_source TEXT CHECK (
        top_position_ls_source IS NULL
        OR top_position_ls_source IN ('live', 'archive')
    ),
    top_position_ls_known_at TIMESTAMPTZ,
    top_account_ls_ratio DOUBLE PRECISION,
    top_account_ls_status TEXT,
    top_account_ls_time TIMESTAMPTZ,
    top_account_ls_source TEXT CHECK (
        top_account_ls_source IS NULL
        OR top_account_ls_source IN ('live', 'archive')
    ),
    top_account_ls_known_at TIMESTAMPTZ,
    -- Liquidations (sum in 5m; NULL when pre-live / NOT_COLLECTED)
    long_liq_usd DOUBLE PRECISION,
    short_liq_usd DOUBLE PRECISION,
    liq_count BIGINT,
    liq_status TEXT,
    -- Orderbook (12-21+; NULL when pre-live / NOT_COLLECTED)
    obi_10bps_avg DOUBLE PRECISION,
    obi_10bps_last DOUBLE PRECISION,
    bid_depth_10bps_usd_avg DOUBLE PRECISION,
    ask_depth_10bps_usd_avg DOUBLE PRECISION,
    spread_bps_avg DOUBLE PRECISION,
    book_status TEXT,
    -- Quality & bookkeeping
    minutes_final SMALLINT NOT NULL DEFAULT 0 CHECK (
        minutes_final >= 0 AND minutes_final <= 5
    ),
    ratios_complete BOOLEAN NOT NULL DEFAULT FALSE,
    revision_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, time)
);

SELECT public.create_hypertable(
    'bn.market_features_5m',
    'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_bn_features_5m_incomplete_ratios
    ON bn.market_features_5m (time DESC)
    WHERE NOT ratios_complete;

ALTER TABLE bn.market_features_5m SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol',
    timescaledb.compress_orderby = 'time DESC'
);

SELECT public.add_compression_policy(
    'bn.market_features_5m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

COMMIT;

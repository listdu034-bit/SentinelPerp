-- Switch live API & rule jobs to Binance data in schema bn (Step S8).
-- Requires migrate_bn_features.sql (bn.market_features_1m & bn.feature_hourly).
-- Nothing in public is altered or deleted; zero OKX rows are copied.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

-- =========================================================================
-- 1. Read-only views in bn mirroring OKX raw tables & rollups
-- =========================================================================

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

-- =========================================================================
-- 2. Empty copies of derived tables in bn (own sequences, indexes & FKs)
-- =========================================================================

-- Phase tables
CREATE TABLE IF NOT EXISTS bn.phase_days (
    LIKE public.phase_days
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.phase_runs (
    LIKE public.phase_runs
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.phase_cycles (
    LIKE public.phase_cycles
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.phase_hours (
    LIKE public.phase_hours
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.phase_hour_run (
    LIKE public.phase_hour_run
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Top warning & top watch tables
CREATE TABLE IF NOT EXISTS bn.top_warning_days (
    LIKE public.top_warning_days
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.top_warning_runs (
    LIKE public.top_warning_runs
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.top_warning_live (
    LIKE public.top_warning_live
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.top_warning_events (
    LIKE public.top_warning_events
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.top_watch_state (
    LIKE public.top_watch_state
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.top_watch_signals (
    LIKE public.top_watch_signals
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Library cases & cycles (minute snapshot tables inherit bn.market_features_1m columns)
CREATE TABLE IF NOT EXISTS bn.library_cases (
    LIKE public.library_cases
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.library_case_minutes (
    LIKE bn.market_features_1m,
    case_id UUID NOT NULL REFERENCES bn.library_cases(id) ON DELETE CASCADE,
    PRIMARY KEY (case_id, symbol, time)
);
CREATE TABLE IF NOT EXISTS bn.library_case_digests (
    LIKE public.library_case_digests
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.library_case_analyses (
    LIKE public.library_case_analyses
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.library_cycles (
    LIKE public.library_cycles
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.library_cycle_legacy_cases (
    LIKE public.library_cycle_legacy_cases
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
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
CREATE TABLE IF NOT EXISTS bn.library_cycle_matches (
    LIKE public.library_cycle_matches
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.library_cycle_analyses (
    LIKE public.library_cycle_analyses
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Cycle watch, anchors, Jev & pick slots
CREATE TABLE IF NOT EXISTS bn.cycle_watch_squeeze (
    LIKE public.cycle_watch_squeeze
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.cycle_watch_rocket (
    LIKE public.cycle_watch_rocket
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.cycle_type_events (
    LIKE public.cycle_type_events
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.case_anchors (
    LIKE public.case_anchors
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.case_signals (
    LIKE public.case_signals
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.jev_decisions (
    LIKE public.jev_decisions
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.jev_exit_observations (
    LIKE public.jev_exit_observations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.pick_slot_events (
    LIKE public.pick_slot_events
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Quality, feed episodes, invalidations & repair/CVD tables
CREATE TABLE IF NOT EXISTS bn.quality_logs (
    LIKE public.quality_logs
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
SELECT public.create_hypertable(
    'bn.quality_logs',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
SELECT public.add_retention_policy(
    'bn.quality_logs',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn.feed_episodes (
    LIKE public.feed_episodes
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
SELECT public.create_hypertable(
    'bn.feed_episodes',
    'started_at',
    chunk_time_interval => INTERVAL '30 days',
    if_not_exists => TRUE
);
SELECT public.add_retention_policy(
    'bn.feed_episodes',
    INTERVAL '180 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn.feature_invalidations (
    LIKE public.feature_invalidations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.feature_invalidations_recent (
    LIKE public.feature_invalidations_recent
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.basis_feature_invalidations (
    LIKE public.basis_feature_invalidations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.liquidation_feature_invalidations (
    LIKE public.liquidation_feature_invalidations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.feature_cvd_invalidations (
    LIKE public.feature_cvd_invalidations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.cvd_rollup_ready (
    LIKE public.cvd_rollup_ready
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.cvd_backfill_days (
    LIKE public.cvd_backfill_days
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.cvd_backfill_progress (
    LIKE public.cvd_backfill_progress
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

CREATE TABLE IF NOT EXISTS bn.mark_index_candle_revisions (
    LIKE public.mark_index_candle_revisions
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
SELECT public.create_hypertable(
    'bn.mark_index_candle_revisions',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
SELECT public.add_retention_policy(
    'bn.mark_index_candle_revisions',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn.trade_repaired_minutes (
    LIKE public.trade_repaired_minutes
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
SELECT public.create_hypertable(
    'bn.trade_repaired_minutes',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
SELECT public.add_retention_policy(
    'bn.trade_repaired_minutes',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

CREATE TABLE IF NOT EXISTS bn.trade_notional_1m (
    LIKE public.trade_notional_1m
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
SELECT public.create_hypertable(
    'bn.trade_notional_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE,
    create_default_indexes => FALSE
);
SELECT public.add_retention_policy(
    'bn.trade_notional_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

-- M2 analysis, cases, vectors & explanations
CREATE TABLE IF NOT EXISTS bn.feature_analysis_tasks (
    LIKE public.feature_analysis_tasks
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.feature_containers (
    LIKE public.feature_containers
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.feature_cases (
    LIKE public.feature_cases
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.feature_vectors (
    LIKE public.feature_vectors
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.analysis_explanations (
    LIKE public.analysis_explanations
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- Coin picks, opportunity models, consensus & mover tables
CREATE TABLE IF NOT EXISTS bn.coin_pick_runs (
    LIKE public.coin_pick_runs
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.coin_picks (
    LIKE public.coin_picks
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.opportunity_models (
    LIKE public.opportunity_models
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.opportunity_predictions (
    LIKE public.opportunity_predictions
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.consensus_runs (
    LIKE public.consensus_runs
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.consensus_conditions (
    LIKE public.consensus_conditions
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.consensus_scans (
    LIKE public.consensus_scans
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.consensus_signals (
    LIKE public.consensus_signals
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.mover_engine_state (
    LIKE public.mover_engine_state
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);
CREATE TABLE IF NOT EXISTS bn.mover_events (
    LIKE public.mover_events
    INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
    INCLUDING CONSTRAINTS INCLUDING INDEXES
);

-- =========================================================================
-- 3. Rebind BIGSERIAL defaults to bn-owned sequences (never share public seqs)
-- =========================================================================

DO $bn_sequences$
DECLARE
    tbl TEXT;
    seq TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'cycle_type_events',
        'case_anchors',
        'case_signals',
        'jev_decisions',
        'jev_exit_observations',
        'pick_slot_events',
        'coin_pick_runs',
        'coin_picks',
        'mover_events'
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
END
$bn_sequences$;

-- =========================================================================
-- 4. Intra-bn foreign keys (LIKE ... INCLUDING CONSTRAINTS omits FKs)
-- =========================================================================

DO $bn_fks$
DECLARE
    fk RECORD;
BEGIN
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
END
$bn_fks$;

COMMIT;

-- =========================================================================
-- 5. Continuous aggregate bn.market_features_status_1h (outside BEGIN/COMMIT)
-- =========================================================================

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

SELECT public.add_continuous_aggregate_policy('bn.market_features_status_1h',
    start_offset => INTERVAL '4 days', end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);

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
DO $bn_cycle_reviews_tbl$
BEGIN
    IF to_regclass('public.library_cycle_reviews') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_cycle_reviews (
            LIKE public.library_cycle_reviews
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
END
$bn_cycle_reviews_tbl$;
DO $bn_cycle_review_claims_tbl$
BEGIN
    IF to_regclass('public.library_cycle_review_claims') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_cycle_review_claims (
            LIKE public.library_cycle_review_claims
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
END
$bn_cycle_review_claims_tbl$;
DO $bn_cycle_feedback_tbl$
BEGIN
    IF to_regclass('public.library_cycle_feedback') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_cycle_feedback (
            LIKE public.library_cycle_feedback
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
END
$bn_cycle_feedback_tbl$;
DO $bn_review_lessons_tbl$
BEGIN
    IF to_regclass('public.library_review_lessons') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_review_lessons (
            LIKE public.library_review_lessons
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
END
$bn_review_lessons_tbl$;
DO $bn_cycle_reports_tbl$
BEGIN
    IF to_regclass('public.library_cycle_reports') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_cycle_reports (
            LIKE public.library_cycle_reports
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
    IF to_regclass('public.library_cycle_reports_v4_archive') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS bn.library_cycle_reports_v4_archive (
            LIKE public.library_cycle_reports_v4_archive
            INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY
            INCLUDING CONSTRAINTS INCLUDING INDEXES
        );
    END IF;
END
$bn_cycle_reports_tbl$;

-- Cycle watch & anchors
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
        'case_signals'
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
            ('library_cycle_reviews', 'library_cycle_reviews_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE SET NULL'),
            ('library_cycle_review_claims', 'library_cycle_review_claims_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('library_cycle_feedback', 'library_cycle_feedback_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE SET NULL'),
            ('library_cycle_feedback', 'library_cycle_feedback_resolved_review_id_fkey',
                'FOREIGN KEY (resolved_review_id) REFERENCES bn.library_cycle_reviews(id) ON DELETE SET NULL'),
            ('library_review_lessons', 'library_review_lessons_superseded_by_fkey',
                'FOREIGN KEY (superseded_by) REFERENCES bn.library_review_lessons(id) ON DELETE SET NULL'),
            ('library_cycle_reports', 'library_cycle_reports_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('library_cycle_reports_v4_archive', 'library_cycle_reports_v4_archive_cycle_id_fkey',
                'FOREIGN KEY (cycle_id) REFERENCES bn.library_cycles(id) ON DELETE CASCADE'),
            ('cvd_backfill_progress', 'cvd_backfill_progress_day_fkey',
                'FOREIGN KEY (day) REFERENCES bn.cvd_backfill_days(day) ON DELETE CASCADE')
        ) AS t(tbl, conname, def)
    LOOP
        IF to_regclass(format('bn.%I', fk.tbl)) IS NULL THEN
            CONTINUE;
        END IF;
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

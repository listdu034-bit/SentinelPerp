-- Rollback Step S8 Binance switch objects in schema bn.
-- Idempotent. NEVER drops bn.market_features_1m, bn.feature_hourly, or schema bn.

DO $rollback_cagg$
BEGIN
    IF to_regclass('bn.market_features_status_1h') IS NOT NULL THEN
        PERFORM public.remove_continuous_aggregate_policy(
            'bn.market_features_status_1h', if_exists => TRUE
        );
    END IF;
END
$rollback_cagg$;

DROP MATERIALIZED VIEW IF EXISTS bn.market_features_status_1h;

BEGIN;
SET LOCAL lock_timeout = '2s';

-- Drop read-only views in bn
DROP VIEW IF EXISTS bn.trades;
DROP VIEW IF EXISTS bn.mark_index_candles;
DROP VIEW IF EXISTS bn.mark_index_prices;
DROP VIEW IF EXISTS bn.orderbook_snapshots;
DROP VIEW IF EXISTS bn.long_short_ratios;
DROP VIEW IF EXISTS bn.liquidations;
DROP VIEW IF EXISTS bn.funding_rates;
DROP VIEW IF EXISTS bn.open_interest;
DROP VIEW IF EXISTS bn.candles_1d;
DROP VIEW IF EXISTS bn.candles_1h;
DROP VIEW IF EXISTS bn.candles_5m;
DROP VIEW IF EXISTS bn.candles;

-- Drop derived tables in bn (children before parents; owned sequences drop with tables)
DROP TABLE IF EXISTS bn.mover_events;
DROP TABLE IF EXISTS bn.mover_engine_state;
DROP TABLE IF EXISTS bn.consensus_signals;
DROP TABLE IF EXISTS bn.consensus_scans;
DROP TABLE IF EXISTS bn.consensus_conditions;
DROP TABLE IF EXISTS bn.consensus_runs;
DROP TABLE IF EXISTS bn.opportunity_predictions;
DROP TABLE IF EXISTS bn.opportunity_models;
DROP TABLE IF EXISTS bn.coin_picks;
DROP TABLE IF EXISTS bn.coin_pick_runs;

DROP TABLE IF EXISTS bn.analysis_explanations;
DROP TABLE IF EXISTS bn.feature_vectors;
DROP TABLE IF EXISTS bn.feature_cases;
DROP TABLE IF EXISTS bn.feature_containers;
DROP TABLE IF EXISTS bn.feature_analysis_tasks;

DROP TABLE IF EXISTS bn.trade_notional_1m;
DROP TABLE IF EXISTS bn.trade_repaired_minutes;
DROP TABLE IF EXISTS bn.mark_index_candle_revisions;
DROP TABLE IF EXISTS bn.cvd_backfill_progress;
DROP TABLE IF EXISTS bn.cvd_backfill_days;
DROP TABLE IF EXISTS bn.cvd_rollup_ready;
DROP TABLE IF EXISTS bn.feature_cvd_invalidations;
DROP TABLE IF EXISTS bn.liquidation_feature_invalidations;
DROP TABLE IF EXISTS bn.basis_feature_invalidations;
DROP TABLE IF EXISTS bn.feature_invalidations_recent;
DROP TABLE IF EXISTS bn.feature_invalidations;
DROP TABLE IF EXISTS bn.feed_episodes;
DROP TABLE IF EXISTS bn.quality_logs;

DROP TABLE IF EXISTS bn.pick_slot_events;
DROP TABLE IF EXISTS bn.jev_exit_observations;
DROP TABLE IF EXISTS bn.jev_decisions;
DROP TABLE IF EXISTS bn.case_signals;
DROP TABLE IF EXISTS bn.case_anchors;
DROP TABLE IF EXISTS bn.cycle_type_events;
DROP TABLE IF EXISTS bn.cycle_watch_rocket;
DROP TABLE IF EXISTS bn.cycle_watch_squeeze;

DROP TABLE IF EXISTS bn.library_cycle_analyses;
DROP TABLE IF EXISTS bn.library_cycle_matches;
DROP TABLE IF EXISTS bn.library_reference_minutes;
DROP TABLE IF EXISTS bn.library_cycle_minutes;
DROP TABLE IF EXISTS bn.library_cycle_legacy_cases;
DROP TABLE IF EXISTS bn.library_cycles;
DROP TABLE IF EXISTS bn.library_case_analyses;
DROP TABLE IF EXISTS bn.library_case_digests;
DROP TABLE IF EXISTS bn.library_case_minutes;
DROP TABLE IF EXISTS bn.library_cases;

DROP TABLE IF EXISTS bn.top_watch_signals;
DROP TABLE IF EXISTS bn.top_watch_state;
DROP TABLE IF EXISTS bn.top_warning_events;
DROP TABLE IF EXISTS bn.top_warning_live;
DROP TABLE IF EXISTS bn.top_warning_runs;
DROP TABLE IF EXISTS bn.top_warning_days;

DROP TABLE IF EXISTS bn.phase_hour_run;
DROP TABLE IF EXISTS bn.phase_hours;
DROP TABLE IF EXISTS bn.phase_cycles;
DROP TABLE IF EXISTS bn.phase_runs;
DROP TABLE IF EXISTS bn.phase_days;

COMMIT;

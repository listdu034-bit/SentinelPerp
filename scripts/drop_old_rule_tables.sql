-- One-time cleanup script to drop all 45 retired old-rule tables (44 active
-- old-rule tables + legacy `opportunities`) from both `bn` and `public` schemas,
-- along with `public.library_case_tags_valid(TEXT[])`.
--
-- Deploy ordering note:
--   Run this script BEFORE starting the new `api` container with `VENUE=binance`
--   because `venue_guard.py` checks `public` relations at startup.
--
-- Intentionally NOT named `migrate_*.sql` so `ci/backend.sh` does not auto-run it.

BEGIN;

-- 1. Drop all 45 retired tables in schema `bn` (child before parent FK order).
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
DROP TABLE IF EXISTS bn.opportunities;

-- 2. Drop all 45 retired tables in schema `public` (child before parent FK order).
DROP TABLE IF EXISTS public.mover_events;
DROP TABLE IF EXISTS public.mover_engine_state;
DROP TABLE IF EXISTS public.consensus_signals;
DROP TABLE IF EXISTS public.consensus_scans;
DROP TABLE IF EXISTS public.consensus_conditions;
DROP TABLE IF EXISTS public.consensus_runs;
DROP TABLE IF EXISTS public.opportunity_predictions;
DROP TABLE IF EXISTS public.opportunity_models;
DROP TABLE IF EXISTS public.coin_picks;
DROP TABLE IF EXISTS public.coin_pick_runs;
DROP TABLE IF EXISTS public.analysis_explanations;
DROP TABLE IF EXISTS public.feature_vectors;
DROP TABLE IF EXISTS public.feature_cases;
DROP TABLE IF EXISTS public.feature_containers;
DROP TABLE IF EXISTS public.feature_analysis_tasks;
DROP TABLE IF EXISTS public.pick_slot_events;
DROP TABLE IF EXISTS public.jev_exit_observations;
DROP TABLE IF EXISTS public.jev_decisions;
DROP TABLE IF EXISTS public.case_signals;
DROP TABLE IF EXISTS public.case_anchors;
DROP TABLE IF EXISTS public.cycle_type_events;
DROP TABLE IF EXISTS public.cycle_watch_rocket;
DROP TABLE IF EXISTS public.cycle_watch_squeeze;
DROP TABLE IF EXISTS public.library_cycle_analyses;
DROP TABLE IF EXISTS public.library_cycle_matches;
DROP TABLE IF EXISTS public.library_reference_minutes;
DROP TABLE IF EXISTS public.library_cycle_minutes;
DROP TABLE IF EXISTS public.library_cycle_legacy_cases;
DROP TABLE IF EXISTS public.library_cycles;
DROP TABLE IF EXISTS public.library_case_analyses;
DROP TABLE IF EXISTS public.library_case_digests;
DROP TABLE IF EXISTS public.library_case_minutes;
DROP TABLE IF EXISTS public.library_cases;
DROP TABLE IF EXISTS public.top_watch_signals;
DROP TABLE IF EXISTS public.top_watch_state;
DROP TABLE IF EXISTS public.top_warning_events;
DROP TABLE IF EXISTS public.top_warning_live;
DROP TABLE IF EXISTS public.top_warning_runs;
DROP TABLE IF EXISTS public.top_warning_days;
DROP TABLE IF EXISTS public.phase_hour_run;
DROP TABLE IF EXISTS public.phase_hours;
DROP TABLE IF EXISTS public.phase_cycles;
DROP TABLE IF EXISTS public.phase_runs;
DROP TABLE IF EXISTS public.phase_days;
DROP TABLE IF EXISTS public.opportunities;

-- 3. Drop retired helper function after both `library_cases` tables are dropped.
DROP FUNCTION IF EXISTS public.library_case_tags_valid(TEXT[]);

COMMIT;

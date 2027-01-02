-- Rollback for scripts/migrate_live_picks_v6.sql.
-- Deploy rollback order: roll back application code first, then run this script.
--
-- Data-safety guarantees (Review 3 #3 & #4):
--   1. Copies bn.live_picks and bn.live_pick_checks into *_v6_backup tables in the
--      same transaction BEFORE dropping any v6 columns.
--   2. Keeps the widened exit_reason CHECK constraint (`bn_live_picks_exit_reason_check`)
--      so rolling back succeeds cleanly even when v6 rows with new exit reasons
--      ('wrong_buy_failed', 'wrong_buy_never_moved', 'exit_unlike_all', 'rule_changed')
--      are already recorded in bn.live_picks.

BEGIN;
SET LOCAL lock_timeout = '2s';

-- Preserve recorded v6 pick & check data before dropping columns
DROP TABLE IF EXISTS bn.live_picks_v6_backup;
CREATE TABLE bn.live_picks_v6_backup AS TABLE bn.live_picks;

DROP TABLE IF EXISTS bn.live_pick_checks_v6_backup;
CREATE TABLE bn.live_pick_checks_v6_backup AS TABLE bn.live_pick_checks;

DROP INDEX IF EXISTS bn.idx_bn_live_picks_post_exit_pending;
DROP INDEX IF EXISTS bn.idx_bn_live_picks_rule_state;

ALTER TABLE bn.live_pick_checks
    DROP COLUMN IF EXISTS story_facts,
    DROP COLUMN IF EXISTS post_breach_kinds,
    DROP COLUMN IF EXISTS kind_comparisons,
    DROP COLUMN IF EXISTS post_kind_dists,
    DROP COLUMN IF EXISTS b_breach_kind,
    DROP COLUMN IF EXISTS c_line,
    DROP COLUMN IF EXISTS b_raw,
    DROP COLUMN IF EXISTS b_value,
    DROP COLUMN IF EXISTS worst_whole_kind,
    DROP COLUMN IF EXISTS c_whole,
    DROP COLUMN IF EXISTS w_eff,
    DROP COLUMN IF EXISTS t75_h,
    DROP COLUMN IF EXISTS d_whole,
    DROP COLUMN IF EXISTS matched_phase,
    DROP COLUMN IF EXISTS current_report_group,
    DROP COLUMN IF EXISTS current_symbol,
    DROP COLUMN IF EXISTS current_cycle_id,
    DROP COLUMN IF EXISTS hold_minutes;

-- Note: bn_live_picks_exit_reason_check is intentionally kept wide (never narrowed)
-- so existing v6 exit reasons remain valid after rollback.

ALTER TABLE bn.live_picks
    DROP COLUMN IF EXISTS post_exit_price_24h,
    DROP COLUMN IF EXISTS post_exit_price_4h,
    DROP COLUMN IF EXISTS post_exit_price_1h,
    DROP COLUMN IF EXISTS net_return_pct,
    DROP COLUMN IF EXISTS funding_rate_sum,
    DROP COLUMN IF EXISTS gross_return_pct,
    DROP COLUMN IF EXISTS hold_minutes,
    DROP COLUMN IF EXISTS latest_eval_bar,
    DROP COLUMN IF EXISTS latest_t75_h,
    DROP COLUMN IF EXISTS latest_d_whole,
    DROP COLUMN IF EXISTS latest_b_kind,
    DROP COLUMN IF EXISTS latest_c_whole,
    DROP COLUMN IF EXISTS latest_c_line,
    DROP COLUMN IF EXISTS latest_w_raw,
    DROP COLUMN IF EXISTS latest_w_eff,
    DROP COLUMN IF EXISTS latest_b_raw,
    DROP COLUMN IF EXISTS latest_b_value,
    DROP COLUMN IF EXISTS switch_history,
    DROP COLUMN IF EXISTS switch_count,
    DROP COLUMN IF EXISTS story_facts,
    DROP COLUMN IF EXISTS top3_matches,
    DROP COLUMN IF EXISTS kind_comparisons,
    DROP COLUMN IF EXISTS entry_story_facts,
    DROP COLUMN IF EXISTS entry_kind_comparisons,
    DROP COLUMN IF EXISTS entry_kind_dists,
    DROP COLUMN IF EXISTS entry_worst_kind,
    DROP COLUMN IF EXISTS entry_t50,
    DROP COLUMN IF EXISTS entry_dist,
    DROP COLUMN IF EXISTS entry_report_group,
    DROP COLUMN IF EXISTS matched_ref_meta,
    DROP COLUMN IF EXISTS matched_report_group,
    DROP COLUMN IF EXISTS matched_point_idx,
    DROP COLUMN IF EXISTS matched_stage,
    DROP COLUMN IF EXISTS matched_point_at,
    DROP COLUMN IF EXISTS matched_symbol,
    DROP COLUMN IF EXISTS matched_cycle_id,
    DROP COLUMN IF EXISTS frozen_base_json,
    DROP COLUMN IF EXISTS scan_rank,
    DROP COLUMN IF EXISTS rule_version;

ALTER TABLE bn.live_pick_scans
    DROP COLUMN IF EXISTS missing_kinds,
    DROP COLUMN IF EXISTS rise_gate_passed,
    DROP COLUMN IF EXISTS rule_version;

DROP TABLE IF EXISTS bn.cycle_report_groups;

COMMIT;

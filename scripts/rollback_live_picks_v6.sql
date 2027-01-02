-- Rollback for scripts/migrate_live_picks_v6.sql.
-- Deploy rollback order: roll back application code first, then run this script.
--
-- Data-safety & clean-schema guarantees (Review 3 #3-#4, Review 6 CI fix):
--   1. Copies bn.live_picks and bn.live_pick_checks into *_v6_backup tables ONLY
--      when rule_version = 6 rows exist in bn.live_picks (leaving schema bn clean
--      when rolling back an empty/v3-only database).
--   2. Never overwrites an existing backup table that holds rows: renames it first
--      with a UTC timestamp suffix before creating the fresh backup.
--   3. Keeps the widened exit_reason CHECK constraint (`bn_live_picks_exit_reason_check`)
--      so rolling back succeeds cleanly even when v6 rows with new exit reasons exist.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $$
DECLARE
    has_rv BOOLEAN := FALSE;
    has_v6_rows BOOLEAN := FALSE;
    backup_exists BOOLEAN := FALSE;
    backup_rows BIGINT := 0;
    utc_suffix TEXT := to_char(now() AT TIME ZONE 'UTC', 'YYYYMMDD_HH24MISS');
    tbl_pair TEXT[];
    src_tbl TEXT;
    bak_tbl TEXT;
    archived_tbl TEXT;
    idx INTEGER;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_picks'
          AND column_name = 'rule_version'
    ) INTO has_rv;

    IF has_rv THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM bn.live_picks WHERE rule_version = 6)'
            INTO has_v6_rows;
    END IF;

    IF has_v6_rows THEN
        FOREACH tbl_pair SLICE 1 IN ARRAY ARRAY[
            ARRAY['live_picks', 'live_picks_v6_backup'],
            ARRAY['live_pick_checks', 'live_pick_checks_v6_backup']
        ]
        LOOP
            src_tbl := tbl_pair[1];
            bak_tbl := tbl_pair[2];
            SELECT to_regclass(format('bn.%I', bak_tbl)) IS NOT NULL
                INTO backup_exists;
            IF backup_exists THEN
                EXECUTE format('SELECT count(*) FROM bn.%I', bak_tbl)
                    INTO backup_rows;
                IF backup_rows > 0 THEN
                    archived_tbl := bak_tbl || '_' || utc_suffix;
                    idx := 1;
                    WHILE to_regclass(format('bn.%I', archived_tbl)) IS NOT NULL LOOP
                        archived_tbl := bak_tbl || '_' || utc_suffix || '_' || idx::TEXT;
                        idx := idx + 1;
                    END LOOP;
                    EXECUTE format(
                        'ALTER TABLE bn.%I RENAME TO %I',
                        bak_tbl,
                        archived_tbl
                    );
                ELSE
                    EXECUTE format('DROP TABLE bn.%I', bak_tbl);
                END IF;
            END IF;
            EXECUTE format(
                'CREATE TABLE bn.%I AS TABLE bn.%I',
                bak_tbl,
                src_tbl
            );
        END LOOP;
    END IF;
END $$;

DROP INDEX IF EXISTS bn.idx_bn_live_picks_post_exit_pending;
DROP INDEX IF EXISTS bn.idx_bn_live_picks_rule_state;

ALTER TABLE bn.live_pick_checks
    DROP COLUMN IF EXISTS story_facts,
    DROP COLUMN IF EXISTS lag_behind_kinds,
    DROP COLUMN IF EXISTS lag_e_k,
    DROP COLUMN IF EXISTS lag_tau,
    DROP COLUMN IF EXISTS lag_value,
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
    DROP COLUMN IF EXISTS latest_lag_e_k,
    DROP COLUMN IF EXISTS latest_lag_behind_kinds,
    DROP COLUMN IF EXISTS latest_lag_behind_count,
    DROP COLUMN IF EXISTS latest_lag_tau,
    DROP COLUMN IF EXISTS latest_lag_value,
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

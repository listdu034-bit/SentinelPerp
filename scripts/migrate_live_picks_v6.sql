-- Live library-match picks v6 additive migration (R1-R11, picks only, never orders).
-- Idempotent; paired with scripts/rollback_live_picks_v6.sql.
-- Existing rows are stamped rule_version = 3 (old rule) so the v6 service closes
-- any old open picks as 'rule_changed' and the v6 scorecard counts rule_version = 6 only.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

-- R9 #5: Report groups of historical cycles (empty for new cycles)
CREATE TABLE IF NOT EXISTS bn.cycle_report_groups (
    cycle_id BIGINT PRIMARY KEY,
    coin TEXT NOT NULL,
    report_group TEXT NOT NULL,
    fit TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Stamp existing rows as rule_version = 3, then set default 6 for new v6 rows.
-- On a second run, the columns already exist so nothing is modified.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_pick_scans'
          AND column_name = 'rule_version'
    ) THEN
        ALTER TABLE bn.live_pick_scans
            ADD COLUMN rule_version INTEGER NOT NULL DEFAULT 3;
        ALTER TABLE bn.live_pick_scans
            ALTER COLUMN rule_version SET DEFAULT 6;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bn'
          AND table_name = 'live_picks'
          AND column_name = 'rule_version'
    ) THEN
        ALTER TABLE bn.live_picks
            ADD COLUMN rule_version INTEGER NOT NULL DEFAULT 3;
        ALTER TABLE bn.live_picks
            ALTER COLUMN rule_version SET DEFAULT 6;
    END IF;
END $$;

-- Scans: rise-gate count, named missing kinds (R5)
ALTER TABLE bn.live_pick_scans
    ADD COLUMN IF NOT EXISTS rise_gate_passed INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS missing_kinds JSONB NOT NULL DEFAULT '[]'::jsonb;

-- Picks: v6 structure-first fields, frozen base, rank, switches, costs, post-exit prices
ALTER TABLE bn.live_picks
    ADD COLUMN IF NOT EXISTS scan_rank INTEGER,
    ADD COLUMN IF NOT EXISTS frozen_base_json JSONB,
    ADD COLUMN IF NOT EXISTS matched_cycle_id BIGINT,
    ADD COLUMN IF NOT EXISTS matched_symbol TEXT,
    ADD COLUMN IF NOT EXISTS matched_point_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS matched_stage TEXT,
    ADD COLUMN IF NOT EXISTS matched_point_idx INTEGER,
    ADD COLUMN IF NOT EXISTS matched_report_group TEXT,
    ADD COLUMN IF NOT EXISTS matched_ref_meta JSONB,
    ADD COLUMN IF NOT EXISTS entry_report_group TEXT,
    ADD COLUMN IF NOT EXISTS entry_dist DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS entry_t50 DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS entry_worst_kind TEXT,
    ADD COLUMN IF NOT EXISTS entry_kind_dists JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS entry_kind_comparisons JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS entry_story_facts JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS kind_comparisons JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS top3_matches JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS story_facts JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS switch_count SMALLINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS switch_history JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS latest_b_value DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_b_raw DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_w_eff DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_w_raw DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_c_line DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_c_whole DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_b_kind TEXT,
    ADD COLUMN IF NOT EXISTS latest_d_whole DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_t75_h DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_lag_value DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_lag_tau DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latest_lag_behind_count SMALLINT,
    ADD COLUMN IF NOT EXISTS latest_lag_behind_kinds JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS latest_lag_e_k JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS latest_eval_bar TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS hold_minutes INTEGER,
    ADD COLUMN IF NOT EXISTS gross_return_pct DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS funding_rate_sum DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS net_return_pct DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS post_exit_price_1h DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS post_exit_price_4h DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS post_exit_price_24h DOUBLE PRECISION;

-- Widen exit_reason CHECK constraint to allow v6 + legacy + rule_changed reasons
DO $$
DECLARE
    cname TEXT;
BEGIN
    FOR cname IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'bn.live_picks'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) ILIKE '%exit_reason%'
    LOOP
        EXECUTE format('ALTER TABLE bn.live_picks DROP CONSTRAINT IF EXISTS %I', cname);
    END LOOP;
END $$;

ALTER TABLE bn.live_picks
    ADD CONSTRAINT bn_live_picks_exit_reason_check CHECK (
        exit_reason IS NULL
        OR exit_reason IN (
            'wrong_buy',
            'wrong_buy_failed',
            'wrong_buy_never_moved',
            'exit_unlike_all',
            'sell_top_fall',
            'split',
            'extended',
            'entry_missing',
            'rule_changed'
        )
    );

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_rule_state
    ON bn.live_picks (rule_version, state, decision_bar DESC, scan_rank ASC NULLS LAST);

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_post_exit_pending
    ON bn.live_picks (exit_bar ASC)
    WHERE state = 'left'
      AND exit_bar IS NOT NULL
      AND exit_reason <> 'entry_missing'
      AND (
          post_exit_price_1h IS NULL
          OR post_exit_price_4h IS NULL
          OR post_exit_price_24h IS NULL
      );

-- Per-5m checks: v6 whole/post metrics, B vs c, kinds side by side, story facts
ALTER TABLE bn.live_pick_checks
    ADD COLUMN IF NOT EXISTS hold_minutes INTEGER,
    ADD COLUMN IF NOT EXISTS current_cycle_id BIGINT,
    ADD COLUMN IF NOT EXISTS current_symbol TEXT,
    ADD COLUMN IF NOT EXISTS current_report_group TEXT,
    ADD COLUMN IF NOT EXISTS matched_phase TEXT,
    ADD COLUMN IF NOT EXISTS d_whole DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS t75_h DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS w_eff DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS c_whole DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS worst_whole_kind TEXT,
    ADD COLUMN IF NOT EXISTS b_value DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS b_raw DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS c_line DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS b_breach_kind TEXT,
    ADD COLUMN IF NOT EXISTS post_kind_dists JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS kind_comparisons JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS post_breach_kinds JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS lag_value DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS lag_tau DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS lag_e_k JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS lag_behind_kinds JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS story_facts JSONB NOT NULL DEFAULT '{}'::jsonb;

COMMIT;

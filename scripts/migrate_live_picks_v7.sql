-- Live library-match picks v7 additive migration (watch first, confirm, then buy).
-- Long only, record only, never orders.
-- Idempotent; paired with scripts/rollback_live_picks_v7.sql.
-- Existing rule_version values (3 / 6) are NEVER modified so old open picks close
-- cleanly as 'rule_changed' and the v7 scorecard counts rule_version = 7 only.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

-- Persisted WATCH state (survives restart, cleared on buy or cancelled entry)
CREATE TABLE IF NOT EXISTS bn.live_pick_watches (
    symbol TEXT PRIMARY KEY,
    rule_version INTEGER NOT NULL DEFAULT 7,
    mark_bar TIMESTAMPTZ NOT NULL,
    mark_price DOUBLE PRECISION NOT NULL,
    watch_low DOUBLE PRECISION NOT NULL,
    mark_oi DOUBLE PRECISION NOT NULL,
    mark_spot_delta DOUBLE PRECISION,
    mark_story TEXT NOT NULL,
    dip_seen BOOLEAN NOT NULL DEFAULT FALSE,
    dip_bar TIMESTAMPTZ,
    last_checked_bar TIMESTAMPTZ NOT NULL,
    last_state TEXT,
    last_story TEXT,
    last_block_reason TEXT,
    last_missing JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bn_live_pick_watches_updated
    ON bn.live_pick_watches (updated_at DESC);

-- Set default rule_version = 7 for new rows (never alters existing rows)
ALTER TABLE bn.live_pick_scans
    ALTER COLUMN rule_version SET DEFAULT 7;

ALTER TABLE bn.live_picks
    ALTER COLUMN rule_version SET DEFAULT 7;

-- Picks: V7 watch/buy record, L_entry, cycle_over/cycle_ended persistence, exit delay
ALTER TABLE bn.live_picks
    ADD COLUMN IF NOT EXISTS watch_route TEXT,
    ADD COLUMN IF NOT EXISTS watch_tag TEXT,
    ADD COLUMN IF NOT EXISTS mark_bar TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS mark_price DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS mark_low DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS entry_low DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS mark_story TEXT,
    ADD COLUMN IF NOT EXISTS buy_story TEXT,
    ADD COLUMN IF NOT EXISTS dip_seen BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS cycle_over_reached BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS cycle_ended BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS exit_delay_bars INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS latest_v7_state TEXT,
    ADD COLUMN IF NOT EXISTS latest_v7_story TEXT,
    ADD COLUMN IF NOT EXISTS latest_v7_missing JSONB NOT NULL DEFAULT '[]'::jsonb;

-- Widen exit_reason CHECK constraint to allow V7 + V6 + legacy + rule_changed reasons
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
            'back_below',
            'two_weak',
            'cycle_over',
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

-- Per-5m checks: V7 state, story, active flag, named missing inputs
ALTER TABLE bn.live_pick_checks
    ADD COLUMN IF NOT EXISTS v7_state TEXT,
    ADD COLUMN IF NOT EXISTS v7_story TEXT,
    ADD COLUMN IF NOT EXISTS v7_active BOOLEAN,
    ADD COLUMN IF NOT EXISTS v7_missing JSONB NOT NULL DEFAULT '[]'::jsonb;

COMMIT;

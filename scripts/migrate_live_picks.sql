-- Live library-match picks tables in schema bn (picks only, never orders).
-- Additive, idempotent migration; paired with scripts/rollback_live_picks.sql.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.live_pick_scans (
    bar_time TIMESTAMPTZ PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    library_version TEXT,
    code_commit TEXT,
    coins_scanned INTEGER NOT NULL DEFAULT 0 CHECK (coins_scanned >= 0),
    skipped JSONB NOT NULL DEFAULT '[]'::jsonb,
    qualified INTEGER NOT NULL DEFAULT 0 CHECK (qualified >= 0),
    near_misses JSONB NOT NULL DEFAULT '[]'::jsonb,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    status TEXT NOT NULL CHECK (status IN ('ok', 'late', 'failed', 'not_scanned')),
    error TEXT
);

CREATE TABLE IF NOT EXISTS bn.live_picks (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    decision_bar TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    entry_bar TIMESTAMPTZ,
    entry_price DOUBLE PRECISION CHECK (entry_price IS NULL OR entry_price > 0),
    library_version TEXT,
    code_commit TEXT,
    median_distance DOUBLE PRECISION,
    threshold DOUBLE PRECISION,
    closeness DOUBLE PRECISION,
    has_spot BOOLEAN NOT NULL DEFAULT FALSE,
    missing JSONB NOT NULL DEFAULT '[]'::jsonb,
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    path JSONB,
    state TEXT NOT NULL CHECK (state IN ('pending', 'holding', 'left')),
    counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_checked_bar TIMESTAMPTZ,
    last_price DOUBLE PRECISION CHECK (last_price IS NULL OR last_price > 0),
    pending_missed_bars SMALLINT NOT NULL DEFAULT 0 CHECK (pending_missed_bars >= 0),
    exit_signal_bar TIMESTAMPTZ,
    exit_bar TIMESTAMPTZ,
    exit_price DOUBLE PRECISION CHECK (exit_price IS NULL OR exit_price > 0),
    exit_reason TEXT CHECK (
        exit_reason IS NULL
        OR exit_reason IN (
            'wrong_buy', 'sell_top_fall', 'split', 'extended', 'entry_missing'
        )
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, decision_bar)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bn_live_picks_one_active_per_symbol
    ON bn.live_picks (symbol) WHERE state <> 'left';

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_decision_bar
    ON bn.live_picks (decision_bar DESC, closeness ASC NULLS LAST, id ASC);

CREATE INDEX IF NOT EXISTS idx_bn_live_picks_state_updated
    ON bn.live_picks (state, exit_bar DESC NULLS LAST, updated_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS bn.live_pick_checks (
    pick_id BIGINT NOT NULL REFERENCES bn.live_picks(id) ON DELETE CASCADE,
    bar_time TIMESTAMPTZ NOT NULL,
    counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    action TEXT NOT NULL,
    price DOUBLE PRECISION CHECK (price IS NULL OR price > 0),
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    PRIMARY KEY (pick_id, bar_time)
);

CREATE TABLE IF NOT EXISTS bn.live_pick_symbol_state (
    symbol TEXT PRIMARY KEY,
    last_exit_bar TIMESTAMPTZ,
    seen_not_buy_since_exit BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;

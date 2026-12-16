-- Coin pick agent step 1 (2026-12-16): measured picks & journal only, no orders.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS coin_pick_runs (
    id BIGSERIAL PRIMARY KEY,
    run_at TIMESTAMPTZ NOT NULL,
    rules_version TEXT NOT NULL,
    n_long INTEGER NOT NULL DEFAULT 0,
    n_short INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('ok', 'failed')),
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_coin_pick_runs_run_at
    ON coin_pick_runs (run_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS coin_picks (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES coin_pick_runs(id) ON DELETE CASCADE,
    picked_at TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('long', 'short')),
    rules_version TEXT NOT NULL,
    rank INTEGER NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    rule_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    price_at_pick DOUBLE PRECISION,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    entry_price DOUBLE PRECISION,
    ai_reason TEXT,
    ai_status TEXT NOT NULL DEFAULT 'pending'
        CHECK (ai_status IN ('pending', 'ok', 'failed', 'skipped')),
    ret_1h DOUBLE PRECISION,
    ret_4h DOUBLE PRECISION,
    ret_24h DOUBLE PRECISION,
    alt_ret_24h DOUBLE PRECISION,
    alt_n INTEGER,
    alt_missing INTEGER,
    mfe_24h DOUBLE PRECISION,
    mae_24h DOUBLE PRECISION,
    first_touch TEXT CHECK (first_touch IN ('tp10', 'sl5', 'both', 'none')),
    censored BOOLEAN NOT NULL DEFAULT FALSE,
    filled_at TIMESTAMPTZ,
    UNIQUE (symbol, direction, picked_at)
);

CREATE INDEX IF NOT EXISTS idx_coin_picks_symbol_dir_picked
    ON coin_picks (symbol, direction, picked_at DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_picked_at
    ON coin_picks (picked_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_unfilled
    ON coin_picks (entry_bar_time, id) WHERE filled_at IS NULL;

COMMIT;

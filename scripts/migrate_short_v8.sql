-- V8 "failed rebound, short" additive migration (RECORD ONLY, no orders).
-- Idempotent; paired with scripts/rollback_short_v8.sql.
-- Does not touch V7 tables (`bn.live_picks`, `bn.live_pick_scans`,
-- `bn.live_pick_checks`, `bn.live_pick_watches`); their rows stay intact.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.v8_scans (
    bar_time TIMESTAMPTZ PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    rule_version INTEGER NOT NULL DEFAULT 8,
    code_commit TEXT,
    status TEXT NOT NULL CHECK (status IN ('ok', 'late', 'failed', 'not_scanned')),
    coins INTEGER NOT NULL DEFAULT 0 CHECK (coins >= 0),
    prefiltered INTEGER NOT NULL DEFAULT 0 CHECK (prefiltered >= 0),
    entries INTEGER NOT NULL DEFAULT 0 CHECK (entries >= 0),
    reason_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    near_misses JSONB NOT NULL DEFAULT '[]'::jsonb,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    error TEXT
);

CREATE TABLE IF NOT EXISTS bn.v8_trades (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    rule_version INTEGER NOT NULL DEFAULT 8,
    code_commit TEXT,
    state TEXT NOT NULL CHECK (
        state IN ('pending_entry', 'open', 'pending_exit', 'closed', 'cancelled')
    ),
    decision_bar TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    decision_close DOUBLE PRECISION CHECK (
        decision_close IS NULL OR decision_close > 0
    ),
    entry_bar TIMESTAMPTZ,
    entry_price DOUBLE PRECISION CHECK (entry_price IS NULL OR entry_price > 0),
    cancel_reason TEXT,
    high_48h DOUBLE PRECISION NOT NULL CHECK (high_48h > 0),
    high_48h_bar TIMESTAMPTZ NOT NULL,
    low_72h DOUBLE PRECISION NOT NULL CHECK (low_72h > 0),
    low_72h_bar TIMESTAMPTZ NOT NULL,
    pump_ratio DOUBLE PRECISION NOT NULL CHECK (pump_ratio > 0),
    weak_k_bar TIMESTAMPTZ NOT NULL,
    rebound_high DOUBLE PRECISION NOT NULL CHECK (rebound_high > 0),
    rebound_gap_pct DOUBLE PRECISION,
    shadow_rebound_high DOUBLE PRECISION NOT NULL CHECK (shadow_rebound_high > 0),
    entry_features JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_checked_bar TIMESTAMPTZ,
    last_price DOUBLE PRECISION CHECK (last_price IS NULL OR last_price > 0),
    max_close_held DOUBLE PRECISION CHECK (
        max_close_held IS NULL OR max_close_held > 0
    ),
    min_close_held DOUBLE PRECISION CHECK (
        min_close_held IS NULL OR min_close_held > 0
    ),
    last_unknown_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    exit_signal_bar TIMESTAMPTZ,
    exit_reason TEXT CHECK (
        exit_reason IS NULL OR exit_reason IN ('take_profit', 'rebound_broken')
    ),
    exit_late BOOLEAN NOT NULL DEFAULT FALSE,
    exit_bar TIMESTAMPTZ,
    exit_price DOUBLE PRECISION CHECK (exit_price IS NULL OR exit_price > 0),
    exit_delay_bars INTEGER NOT NULL DEFAULT 0 CHECK (exit_delay_bars >= 0),
    hold_minutes INTEGER CHECK (hold_minutes IS NULL OR hold_minutes >= 0),
    gross_return_pct DOUBLE PRECISION,
    fee_pct DOUBLE PRECISION NOT NULL DEFAULT 0.20,
    funding_pct DOUBLE PRECISION,
    funding_resolved BOOLEAN NOT NULL DEFAULT FALSE,
    funding_settlements JSONB NOT NULL DEFAULT '[]'::jsonb,
    net_return_pct DOUBLE PRECISION,
    market_median_ratio DOUBLE PRECISION CHECK (
        market_median_ratio IS NULL OR market_median_ratio > 0
    ),
    market_coin_count INTEGER CHECK (
        market_coin_count IS NULL OR market_coin_count >= 0
    ),
    market_short_return_pct DOUBLE PRECISION,
    excess_return_pct DOUBLE PRECISION,
    pump_reset_seen BOOLEAN NOT NULL DEFAULT FALSE,
    pump_reset_bar TIMESTAMPTZ,
    shadow_state TEXT NOT NULL DEFAULT 'pending' CHECK (
        shadow_state IN (
            'pending', 'open', 'pending_exit', 'closed', 'cancelled'
        )
    ),
    shadow_last_checked_bar TIMESTAMPTZ,
    shadow_exit_signal_bar TIMESTAMPTZ,
    shadow_exit_reason TEXT CHECK (
        shadow_exit_reason IS NULL
        OR shadow_exit_reason IN ('take_profit', 'rebound_broken')
    ),
    shadow_exit_bar TIMESTAMPTZ,
    shadow_exit_price DOUBLE PRECISION CHECK (
        shadow_exit_price IS NULL OR shadow_exit_price > 0
    ),
    shadow_gross_return_pct DOUBLE PRECISION,
    shadow_net_return_pct DOUBLE PRECISION,
    entry_cycle_id BIGINT,
    entry_cycle_status TEXT,
    entry_cycle_phase TEXT,
    cycle_id BIGINT,
    cycle_status TEXT,
    cycle_phase TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, decision_bar)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bn_v8_trades_one_active_per_symbol
    ON bn.v8_trades (symbol)
    WHERE state IN ('pending_entry', 'open', 'pending_exit');

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_state_exit
    ON bn.v8_trades (state, exit_bar DESC NULLS LAST, decision_bar DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_scorecard
    ON bn.v8_trades (rule_version, exit_bar ASC, symbol ASC)
    WHERE state = 'closed';

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_shadow_active
    ON bn.v8_trades (shadow_state)
    WHERE shadow_state IN ('open', 'pending_exit');

CREATE INDEX IF NOT EXISTS idx_bn_v8_trades_symbol_closed
    ON bn.v8_trades (symbol, exit_bar DESC, id DESC)
    WHERE state = 'closed';

COMMIT;

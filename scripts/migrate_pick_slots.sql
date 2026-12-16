-- 8 live long-entry pick slots, exit-signal log, Jev v2-long chooser, and demo bot (decision 25).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS pick_slot_events (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('long', 'short')),
    slot_index INTEGER NOT NULL CHECK (slot_index BETWEEN 1 AND 8),
    entered_at TIMESTAMPTZ NOT NULL,
    exited_at TIMESTAMPTZ,
    enter_reason TEXT NOT NULL,
    exit_reason TEXT CHECK (exit_reason IN ('rank_drop', 'banned', 'ineligible')),
    rule_tier INTEGER NOT NULL,
    rule_sources JSONB NOT NULL DEFAULT '[]'::jsonb,
    rule_tags JSONB NOT NULL DEFAULT '[]'::jsonb,
    strength DOUBLE PRECISION NOT NULL,
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    price_at_enter DOUBLE PRECISION,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    entry_price DOUBLE PRECISION,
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
    filled_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_pick_slot_events_active_sym_dir
    ON pick_slot_events (symbol, direction) WHERE exited_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_pick_slot_events_entered
    ON pick_slot_events (entered_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_pick_slot_events_unfilled
    ON pick_slot_events (entry_bar_time, id) WHERE filled_at IS NULL;

CREATE TABLE IF NOT EXISTS jev_exit_observations (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    signal TEXT NOT NULL CHECK (signal IN ('hint_avoid', 'past_top')),
    event_at TIMESTAMPTZ NOT NULL,
    UNIQUE (symbol, signal, event_at)
);

CREATE INDEX IF NOT EXISTS idx_jev_exit_observations_sym_time
    ON jev_exit_observations (symbol, event_at DESC);

CREATE TABLE IF NOT EXISTS jev_decisions (
    id BIGSERIAL PRIMARY KEY,
    decided_at TIMESTAMPTZ NOT NULL,
    trigger_reason TEXT NOT NULL CHECK (trigger_reason IN ('slot_change', 'periodic')),
    schema_version TEXT NOT NULL,
    model_id TEXT,
    chooser_kind TEXT NOT NULL CHECK (chooser_kind IN ('jev', 'null')),
    status TEXT NOT NULL CHECK (status IN ('ok', 'none', 'error', 'circuit_open', 'no_key')),
    error TEXT,
    input_hash TEXT NOT NULL,
    request_json JSONB NOT NULL,
    raw_response_json JSONB,
    latency_ms INTEGER,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    slots_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    random_picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    rule_top2_picks JSONB NOT NULL DEFAULT '[]'::jsonb,
    jev_outcomes JSONB,
    random_outcomes JSONB,
    rule_top2_outcomes JSONB,
    jev_tp10 INTEGER,
    jev_n INTEGER,
    jev_avg_ret_24h DOUBLE PRECISION,
    jev_censored BOOLEAN NOT NULL DEFAULT FALSE,
    jev_bracket_avg_ret DOUBLE PRECISION,
    jev_signal_outcomes JSONB,
    jev_signal_avg_ret DOUBLE PRECISION,
    jev_signal_wins INTEGER,
    jev_signal_exits INTEGER,
    jev_uncapped_avg_ret DOUBLE PRECISION,
    random_tp10 INTEGER,
    random_n INTEGER,
    random_avg_ret_24h DOUBLE PRECISION,
    random_censored BOOLEAN NOT NULL DEFAULT FALSE,
    random_bracket_avg_ret DOUBLE PRECISION,
    random_signal_avg_ret DOUBLE PRECISION,
    rule_top2_tp10 INTEGER,
    rule_top2_n INTEGER,
    rule_top2_avg_ret_24h DOUBLE PRECISION,
    rule_top2_censored BOOLEAN NOT NULL DEFAULT FALSE,
    rule_top2_bracket_avg_ret DOUBLE PRECISION,
    rule_top2_signal_avg_ret DOUBLE PRECISION,
    filled_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jev_decisions_decided
    ON jev_decisions (decided_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_jev_decisions_unfilled
    ON jev_decisions (entry_bar_time, id) WHERE filled_at IS NULL;

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS jev_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS jev_max_positions INTEGER NOT NULL DEFAULT 2;
ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 2);

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'consensus',
    ADD COLUMN IF NOT EXISTS decision_id BIGINT,
    ADD COLUMN IF NOT EXISTS exit_signal TEXT,
    ADD COLUMN IF NOT EXISTS exit_signal_at TIMESTAMPTZ;
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev'));
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN (
        'tp', 'sl', 'time', 'manual', 'liquidation', 'unknown', 'signal'
    ));
ALTER TABLE trade_bot_trades
    ALTER COLUMN condition_id DROP NOT NULL;

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_jev_cooldown
    ON trade_bot_trades (exchange, env, source, symbol, side, created_at DESC)
    WHERE source = 'jev';

COMMIT;

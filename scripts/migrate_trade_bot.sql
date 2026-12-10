-- Demo trading settings and execution ledger.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS trade_bot_settings (
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    pct NUMERIC NOT NULL DEFAULT 0.10 CHECK (pct > 0 AND pct <= 0.25),
    max_positions INTEGER NOT NULL DEFAULT 5 CHECK (max_positions BETWEEN 1 AND 10),
    daily_loss_pct NUMERIC NOT NULL DEFAULT 0.03 CHECK (daily_loss_pct > 0 AND daily_loss_pct <= 0.2),
    stopped_reason TEXT,
    stopped_day DATE,
    last_run TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, env)
);

CREATE TABLE IF NOT EXISTS trade_bot_trades (
    id BIGSERIAL PRIMARY KEY,
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    signal_hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    condition_id UUID NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    cl_ord_id TEXT UNIQUE NOT NULL,
    account_uid TEXT,
    status TEXT NOT NULL CHECK (status IN ('skipped', 'pending', 'open', 'closed', 'failed')),
    skip_reason TEXT,
    size NUMERIC,
    ct_val NUMERIC,
    ref_px NUMERIC,
    entry_px NUMERIC,
    tp_px NUMERIC,
    sl_px NUMERIC,
    opened_at TIMESTAMPTZ,
    exit_px NUMERIC,
    closed_at TIMESTAMPTZ,
    exit_reason TEXT CHECK (exit_reason IN ('tp', 'sl', 'time', 'manual', 'liquidation', 'unknown')),
    close_requested_at TIMESTAMPTZ,
    close_confirmed_at TIMESTAMPTZ,
    missing_since TIMESTAMPTZ,
    pnl_usdt NUMERIC,
    fee_usdt NUMERIC,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (exchange, env, signal_hour, symbol, condition_id)
);

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_active
    ON trade_bot_trades (status) WHERE status IN ('pending', 'open');

COMMIT;

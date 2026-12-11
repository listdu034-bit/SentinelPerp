BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS manual_trade_settings (
    exchange TEXT NOT NULL,
    env TEXT NOT NULL CHECK (env IN ('demo', 'live')),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    stop_generation BIGINT NOT NULL DEFAULT 0,
    max_notional_usdt NUMERIC NOT NULL DEFAULT 20 CHECK (max_notional_usdt > 0),
    max_positions INTEGER NOT NULL DEFAULT 2 CHECK (max_positions > 0),
    max_leverage INTEGER NOT NULL DEFAULT 1 CHECK (max_leverage BETWEEN 1 AND 5),
    daily_loss_usdt NUMERIC NOT NULL DEFAULT 10 CHECK (daily_loss_usdt > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, env)
);

ALTER TABLE manual_trade_settings
    ADD COLUMN IF NOT EXISTS stop_generation BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS manual_trade_actions (
    id UUID PRIMARY KEY,
    exchange TEXT NOT NULL,
    env TEXT NOT NULL CHECK (env IN ('demo', 'live')),
    account_uid TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN (
        'place', 'amend', 'cancel', 'close', 'amend_tpsl', 'cancel_tpsl'
    )),
    symbol TEXT NOT NULL,
    request JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'preview', 'sending', 'ok', 'rejected', 'unknown', 'expired'
    )),
    cl_ord_id TEXT CHECK (cl_ord_id ~ '^[A-Za-z0-9]{1,32}$'),
    ord_id TEXT,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    sent_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_manual_trade_actions_audit
    ON manual_trade_actions (exchange, env, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_manual_trade_actions_sent
    ON manual_trade_actions (exchange, env, sent_at) WHERE sent_at IS NOT NULL;

COMMIT;

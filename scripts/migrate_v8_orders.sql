-- V8 automated OKX order execution columns, constraints, and breaker counter.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE exchange_order_settings
    ADD COLUMN IF NOT EXISTS auto_consecutive_errors INTEGER NOT NULL DEFAULT 0
        CHECK (auto_consecutive_errors >= 0);

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS v8_trade_id BIGINT,
    ADD COLUMN IF NOT EXISTS ord_id TEXT,
    ADD COLUMN IF NOT EXISTS filled_sz NUMERIC,
    ADD COLUMN IF NOT EXISTS requested_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS used_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS leverage_reason TEXT,
    ADD COLUMN IF NOT EXISTS margin_usdt NUMERIC,
    ADD COLUMN IF NOT EXISTS liq_px NUMERIC,
    ADD COLUMN IF NOT EXISTS stop_algo_id TEXT,
    ADD COLUMN IF NOT EXISTS stop_cl_ord_id TEXT,
    ADD COLUMN IF NOT EXISTS stop_missing_since TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS unknown_first_checked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS pos_mode TEXT,
    ADD COLUMN IF NOT EXISTS close_cl_ord_id TEXT,
    ADD COLUMN IF NOT EXISTS close_unknown_since TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS closed_sz NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS close_attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS stop_cleanup_pending BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_status_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_status_check
    CHECK (status IN ('skipped', 'submitting', 'pending', 'open', 'closed', 'failed'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev', 'rule_top2', 'v8'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN (
        'tp', 'sl', 'time', 'manual', 'liquidation', 'unknown', 'signal',
        'stop_missing', 'liq_inside_stop', 'cancelled'
    ));

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_trade_id
    ON trade_bot_trades (v8_trade_id)
    WHERE v8_trade_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_active_symbol
    ON trade_bot_trades (exchange, env, symbol)
    WHERE source = 'v8' AND status IN ('submitting', 'pending', 'open');

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_recent
    ON trade_bot_trades (exchange, env, source, status, created_at DESC)
    WHERE source = 'v8';

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_v8_stop_cleanup
    ON trade_bot_trades (exchange, env, closed_at ASC)
    WHERE source = 'v8' AND status = 'closed' AND stop_cleanup_pending = TRUE;

COMMIT;

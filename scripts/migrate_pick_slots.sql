-- Demo bot Jev columns and constraints (decision 25).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS jev_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS jev_max_positions INTEGER NOT NULL DEFAULT 2;
ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 5);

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

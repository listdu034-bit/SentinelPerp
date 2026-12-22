-- Demo order_source setting and auto trade source constraint (decisions 39 & 40).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS order_source TEXT NOT NULL DEFAULT 'rule_top2';
ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_order_source_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_order_source_check
    CHECK (order_source IN ('rule_top2', 'jev'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev', 'rule_top2'));

DROP INDEX IF EXISTS idx_trade_bot_trades_jev_cooldown;
CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_jev_cooldown
    ON trade_bot_trades (exchange, env, symbol, side, created_at DESC)
    WHERE source IN ('jev', 'rule_top2');

COMMIT;

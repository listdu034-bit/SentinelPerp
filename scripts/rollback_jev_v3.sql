-- Rollback demo order_source setting and auto trade source constraint (decisions 39 & 40).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_trade_bot_trades_jev_cooldown;
DELETE FROM trade_bot_trades WHERE source = 'rule_top2';
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev'));
CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_jev_cooldown
    ON trade_bot_trades (exchange, env, source, symbol, side, created_at DESC)
    WHERE source = 'jev';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_order_source_check;
ALTER TABLE trade_bot_settings
    DROP COLUMN IF EXISTS order_source;

COMMIT;

-- Rollback OKX coin gate columns and indexes on trade_bot_trades.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_trade_bot_trades_one_active_okx_symbol;
DROP INDEX IF EXISTS idx_trade_bot_trades_binance_symbol;

ALTER TABLE trade_bot_trades
    DROP COLUMN IF EXISTS okx_price_mult,
    DROP COLUMN IF EXISTS binance_symbol;

COMMIT;

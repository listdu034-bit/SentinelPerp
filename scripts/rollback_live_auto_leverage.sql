-- Rollback selectable leverage for OKX live auto-trading.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    DROP COLUMN IF EXISTS auto_leverage;

COMMIT;

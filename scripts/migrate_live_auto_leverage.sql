-- Selectable leverage (1x-3x isolated) for OKX live auto-trading.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS auto_leverage INTEGER NOT NULL DEFAULT 1;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_auto_leverage_check
    CHECK (auto_leverage BETWEEN 1 AND 20);

COMMIT;

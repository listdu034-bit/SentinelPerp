-- Upgrade OKX live auto-trading to 5 equal-split positions and 1x-20x leverage (decision 45).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_auto_leverage_check
    CHECK (auto_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 5);

ALTER TABLE trade_bot_settings
    ALTER COLUMN jev_max_positions SET DEFAULT 5;

UPDATE trade_bot_settings
SET max_positions = 5,
    jev_max_positions = 5,
    updated_at = now()
WHERE exchange = 'okx'
  AND env = 'live';

COMMIT;

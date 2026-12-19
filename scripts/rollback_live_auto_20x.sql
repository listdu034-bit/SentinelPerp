-- Rollback 5-position / 20x leverage upgrade for OKX live auto-trading.
BEGIN;
SET LOCAL lock_timeout = '2s';

UPDATE trade_bot_settings
SET auto_leverage = LEAST(auto_leverage, 3),
    updated_at = now()
WHERE auto_leverage > 3;

UPDATE trade_bot_settings
SET jev_max_positions = LEAST(jev_max_positions, 2),
    updated_at = now()
WHERE jev_max_positions > 2;

UPDATE trade_bot_settings
SET max_positions = LEAST(max_positions, 2),
    updated_at = now()
WHERE exchange = 'okx'
  AND env = 'live'
  AND max_positions > 2;

ALTER TABLE trade_bot_settings
    ALTER COLUMN jev_max_positions SET DEFAULT 2;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_auto_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_auto_leverage_check
    CHECK (auto_leverage BETWEEN 1 AND 3);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_jev_max_positions_check
    CHECK (jev_max_positions BETWEEN 1 AND 2);

COMMIT;

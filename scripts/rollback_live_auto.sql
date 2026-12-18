-- Rollback live auto-trading settings columns and live seed row.
BEGIN;
SET LOCAL lock_timeout = '2s';

DELETE FROM trade_bot_settings
WHERE exchange = 'okx' AND env = 'live';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_max_notional_usdt_check;
ALTER TABLE trade_bot_settings
    DROP COLUMN IF EXISTS disarm_reason,
    DROP COLUMN IF EXISTS disarmed_at,
    DROP COLUMN IF EXISTS armed_at,
    DROP COLUMN IF EXISTS consecutive_errors,
    DROP COLUMN IF EXISTS max_notional_usdt,
    DROP COLUMN IF EXISTS allow_short,
    DROP COLUMN IF EXISTS allow_long;

COMMIT;

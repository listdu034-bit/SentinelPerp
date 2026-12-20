-- Rollback separate long/short leverage and configurable live risk parameters.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_long_leverage_check,
    DROP CONSTRAINT IF EXISTS trade_bot_settings_short_leverage_check,
    DROP CONSTRAINT IF EXISTS trade_bot_settings_cooldown_hours_check,
    DROP CONSTRAINT IF EXISTS trade_bot_settings_daily_loss_pct_check;

ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_daily_loss_pct_check
    CHECK (daily_loss_pct > 0 AND daily_loss_pct <= 0.2);

ALTER TABLE trade_bot_settings
    DROP COLUMN IF EXISTS long_leverage,
    DROP COLUMN IF EXISTS short_leverage,
    DROP COLUMN IF EXISTS cooldown_hours;

COMMIT;

-- Separate long/short leverage and configurable live risk parameters (decision 47 step 3).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS long_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS short_leverage INTEGER,
    ADD COLUMN IF NOT EXISTS cooldown_hours INTEGER NOT NULL DEFAULT 24;

UPDATE trade_bot_settings
SET long_leverage = COALESCE(long_leverage, auto_leverage, 1),
    short_leverage = COALESCE(short_leverage, auto_leverage, 1);

ALTER TABLE trade_bot_settings
    ALTER COLUMN long_leverage SET DEFAULT 1,
    ALTER COLUMN long_leverage SET NOT NULL,
    ALTER COLUMN short_leverage SET DEFAULT 1,
    ALTER COLUMN short_leverage SET NOT NULL;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_long_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_long_leverage_check
    CHECK (long_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_short_leverage_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_short_leverage_check
    CHECK (short_leverage BETWEEN 1 AND 20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_daily_loss_pct_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_daily_loss_pct_check
    CHECK (daily_loss_pct >= 0.01 AND daily_loss_pct <= 0.20);

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_cooldown_hours_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_cooldown_hours_check
    CHECK (cooldown_hours BETWEEN 1 AND 168);

COMMIT;

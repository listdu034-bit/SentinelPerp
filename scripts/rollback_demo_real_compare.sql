BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    DROP COLUMN IF EXISTS trigger_kind,
    DROP COLUMN IF EXISTS trigger_px,
    DROP COLUMN IF EXISTS funding_usdt,
    DROP COLUMN IF EXISTS trigger_checked_at,
    DROP COLUMN IF EXISTS real_kind,
    DROP COLUMN IF EXISTS real_px,
    DROP COLUMN IF EXISTS real_at,
    DROP COLUMN IF EXISTS real_ret;

COMMIT;

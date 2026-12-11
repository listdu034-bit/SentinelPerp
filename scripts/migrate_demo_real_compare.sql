BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS trigger_kind TEXT CHECK (trigger_kind IN ('tp', 'sl')),
    ADD COLUMN IF NOT EXISTS trigger_px NUMERIC,
    ADD COLUMN IF NOT EXISTS funding_usdt NUMERIC,
    ADD COLUMN IF NOT EXISTS trigger_checked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS real_kind TEXT CHECK (real_kind IN ('tp', 'sl', 'time')),
    ADD COLUMN IF NOT EXISTS real_px NUMERIC,
    ADD COLUMN IF NOT EXISTS real_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS real_ret DOUBLE PRECISION;

COMMIT;

-- Per-exchange auto-order switch columns on exchange_order_settings.
-- Default OFF; only the user turns it on via Settings.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE exchange_order_settings
    ADD COLUMN IF NOT EXISTS auto_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS auto_enabled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS auto_disabled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS auto_disabled_reason TEXT;

COMMIT;

-- Rollback per-exchange auto-order switch columns on exchange_order_settings.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE exchange_order_settings
    DROP COLUMN IF EXISTS auto_disabled_reason,
    DROP COLUMN IF EXISTS auto_disabled_at,
    DROP COLUMN IF EXISTS auto_enabled_at,
    DROP COLUMN IF EXISTS auto_enabled;

COMMIT;

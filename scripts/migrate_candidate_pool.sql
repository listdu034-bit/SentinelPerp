-- Switch default auto order_source to Jev (decision 42).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ALTER COLUMN order_source SET DEFAULT 'jev';

UPDATE trade_bot_settings
SET order_source = 'jev',
    updated_at = now()
WHERE exchange = 'okx'
  AND env IN ('demo', 'live');

COMMIT;

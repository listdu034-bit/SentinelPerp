-- Rollback candidate pool migration.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ALTER COLUMN order_source SET DEFAULT 'rule_top2';

UPDATE trade_bot_settings
SET order_source = 'rule_top2',
    updated_at = now()
WHERE exchange = 'okx'
  AND env IN ('demo', 'live');

COMMIT;

-- Rollback candidate pool migration (preserve historical pick_slot_events rows).
BEGIN;
SET LOCAL lock_timeout = '2s';

UPDATE pick_slot_events
SET exit_reason = 'rank_drop'
WHERE exit_reason = 'pool_retired';

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_exit_reason_check;
ALTER TABLE pick_slot_events
    ADD CONSTRAINT pick_slot_events_exit_reason_check
    CHECK (exit_reason IN ('rank_drop', 'banned', 'ineligible'));

ALTER TABLE trade_bot_settings
    ALTER COLUMN order_source SET DEFAULT 'rule_top2';

UPDATE trade_bot_settings
SET order_source = 'rule_top2',
    updated_at = now()
WHERE exchange = 'okx'
  AND env IN ('demo', 'live');

COMMIT;

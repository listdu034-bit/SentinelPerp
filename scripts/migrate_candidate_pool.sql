-- Retire 8-slot pool state machine and switch default auto order_source to Jev (decision 42).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE pick_slot_events
    DROP CONSTRAINT IF EXISTS pick_slot_events_exit_reason_check;
ALTER TABLE pick_slot_events
    ADD CONSTRAINT pick_slot_events_exit_reason_check
    CHECK (exit_reason IN ('rank_drop', 'banned', 'ineligible', 'pool_retired'));

UPDATE pick_slot_events
SET exited_at = now(),
    exit_reason = 'pool_retired',
    snapshot = coalesce(snapshot, '{}'::jsonb) || '{"exit_detail": "pool_retired"}'::jsonb
WHERE exited_at IS NULL;

ALTER TABLE trade_bot_settings
    ALTER COLUMN order_source SET DEFAULT 'jev';

UPDATE trade_bot_settings
SET order_source = 'jev',
    updated_at = now()
WHERE exchange = 'okx'
  AND env IN ('demo', 'live');

COMMIT;

-- Rollback 8 live long-entry pick slots, exit observations, Jev log, and demo bot columns.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_trade_bot_trades_jev_cooldown;
DELETE FROM trade_bot_trades
WHERE source = 'jev' OR condition_id IS NULL OR exit_reason = 'signal';
ALTER TABLE trade_bot_trades
    ALTER COLUMN condition_id SET NOT NULL;
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN ('tp', 'sl', 'time', 'manual', 'liquidation', 'unknown'));
ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    DROP COLUMN IF EXISTS exit_signal_at,
    DROP COLUMN IF EXISTS exit_signal,
    DROP COLUMN IF EXISTS decision_id,
    DROP COLUMN IF EXISTS source;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_jev_max_positions_check;
ALTER TABLE trade_bot_settings
    DROP COLUMN IF EXISTS jev_max_positions,
    DROP COLUMN IF EXISTS jev_enabled;

DROP TABLE IF EXISTS jev_decisions;
DROP TABLE IF EXISTS jev_exit_observations;
DROP TABLE IF EXISTS pick_slot_events;

COMMIT;
